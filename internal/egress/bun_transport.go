package egress

import (
	"bufio"
	"bytes"
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"strings"
	"sync"
	"time"
)

//go:embed bun_runner.js
var bunRunnerSource string

// UpstreamTransport 按配置使用 Bun 或 Go 发出真实上游请求；出口代理不由运行时隐式决定。
type UpstreamTransport struct {
	native                *http.Transport
	bunPath               string
	proxyURL              string
	tlsCompat             bool
	responseHeaderTimeout time.Duration
	command               func(context.Context, string, ...string) *exec.Cmd
}

// NewUpstreamTransport 创建与出口节点绑定的上游传输层。
func NewUpstreamTransport(proxyRawURL string, tlsCompat bool, bunPath string) (*UpstreamTransport, error) {
	normalizedProxy, err := NormalizeProxyURL(proxyRawURL)
	if err != nil {
		return nil, err
	}
	native, err := NewHTTPTransport(proxyRawURL, tlsCompat)
	if err != nil {
		return nil, err
	}
	return &UpstreamTransport{
		native: native, bunPath: strings.TrimSpace(bunPath),
		proxyURL: normalizedProxy, tlsCompat: tlsCompat,
		responseHeaderTimeout: upstreamResponseHeaderTimeout, command: exec.CommandContext,
	}, nil
}

func (t *UpstreamTransport) RoundTrip(request *http.Request) (*http.Response, error) {
	if t.bunPath == "" || t.tlsCompat {
		return t.native.RoundTrip(request)
	}
	return t.roundTripBun(request)
}

func (t *UpstreamTransport) CloseIdleConnections() {
	t.native.CloseIdleConnections()
}

type bunRequest struct {
	URL     string            `json:"url"`
	Method  string            `json:"method"`
	Headers map[string]string `json:"headers"`
	Proxy   string            `json:"proxy"`
}

type bunResponse struct {
	Status     int               `json:"status"`
	StatusText string            `json:"statusText"`
	Headers    map[string]string `json:"headers"`
}

type limitedErrorBuffer struct {
	buf bytes.Buffer
}

func (b *limitedErrorBuffer) Write(payload []byte) (int, error) {
	const maxStderrBytes = 8192
	consumed := len(payload)
	if remaining := maxStderrBytes - b.buf.Len(); remaining > 0 {
		if len(payload) > remaining {
			payload = payload[:remaining]
		}
		_, _ = b.buf.Write(payload)
	}
	return consumed, nil
}

type runnerBody struct {
	reader    io.ReadCloser
	cmd       *exec.Cmd
	cancel    context.CancelFunc
	waitDone  chan struct{}
	stdinDone <-chan struct{}
	closeOnce sync.Once
}

func (b *runnerBody) Read(payload []byte) (int, error) {
	n, err := b.reader.Read(payload)
	if err != nil {
		_ = b.Close()
	}
	return n, err
}

func (b *runnerBody) Close() error {
	b.closeOnce.Do(func() {
		b.cancel()
		_ = b.reader.Close()
		<-b.stdinDone
		go func() {
			_ = b.cmd.Wait()
			close(b.waitDone)
		}()
		<-b.waitDone
	})
	return nil
}

func (t *UpstreamTransport) roundTripBun(request *http.Request) (*http.Response, error) {
	metadata, err := json.Marshal(bunRequest{
		URL: request.URL.String(), Method: request.Method,
		Headers: flattenHeaders(request.Header), Proxy: t.proxyURL,
	})
	if err != nil {
		return nil, fmt.Errorf("序列化上游请求参数失败: %w", err)
	}
	metadata = append(metadata, '\n')

	ctx, cancel := context.WithCancel(request.Context())
	cmd := t.command(ctx, t.bunPath, "--eval", bunRunnerSource)
	cmd.Env = environmentWithoutInheritedProxy(os.Environ())
	stdin, err := cmd.StdinPipe()
	if err != nil {
		cancel()
		return nil, fmt.Errorf("创建上游请求管道失败: %w", err)
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		cancel()
		_ = stdin.Close()
		return nil, fmt.Errorf("创建上游响应管道失败: %w", err)
	}
	stderr := &limitedErrorBuffer{}
	cmd.Stderr = stderr
	if err := cmd.Start(); err != nil {
		cancel()
		_ = stdout.Close()
		_ = stdin.Close()
		return nil, fmt.Errorf("启动 Bun 上游执行器失败: %w", err)
	}

	stdinDone := make(chan struct{})
	go func() {
		defer close(stdinDone)
		defer stdin.Close()
		if _, err := stdin.Write(metadata); err != nil {
			return
		}
		if request.Body != nil {
			defer request.Body.Close()
			_, _ = io.Copy(stdin, request.Body)
		}
	}()

	abort := func() {
		cancel()
		_ = stdout.Close()
		<-stdinDone
		_ = cmd.Wait()
	}
	buffered := bufio.NewReader(stdout)
	preambleResult := make(chan struct {
		data []byte
		err  error
	}, 1)
	go func() {
		preamble, err := readRunnerPreamble(buffered)
		preambleResult <- struct {
			data []byte
			err  error
		}{data: preamble, err: err}
	}()
	timer := time.NewTimer(t.responseHeaderTimeout)
	defer timer.Stop()
	var preamble []byte
	select {
	case <-request.Context().Done():
		abort()
		return nil, request.Context().Err()
	case <-timer.C:
		abort()
		return nil, fmt.Errorf("等待上游响应头超过 %s: %w", t.responseHeaderTimeout, context.DeadlineExceeded)
	case result := <-preambleResult:
		if result.err != nil {
			abort()
			return nil, fmt.Errorf("Bun 上游请求失败: %w: %s", result.err, stderr.buf.String())
		}
		preamble = result.data
	}
	var event bunResponse
	if err := json.Unmarshal(preamble, &event); err != nil || event.Status < 100 || event.Status > 999 {
		abort()
		if err == nil {
			err = errors.New("无效的上游响应元数据")
		}
		return nil, fmt.Errorf("解析 Bun 上游响应失败: %w: %s", err, stderr.buf.String())
	}

	header := make(http.Header, len(event.Headers))
	for key, value := range event.Headers {
		header.Set(key, value)
	}
	statusText := event.StatusText
	if statusText == "" {
		statusText = http.StatusText(event.Status)
	}
	return &http.Response{
		Status:     fmt.Sprintf("%d %s", event.Status, statusText),
		StatusCode: event.Status,
		Proto:      "HTTP/1.1",
		ProtoMajor: 1,
		ProtoMinor: 1,
		Header:     header,
		Body: &runnerBody{
			reader: &struct {
				io.Reader
				io.Closer
			}{Reader: buffered, Closer: stdout},
			cmd: cmd, cancel: cancel, waitDone: make(chan struct{}), stdinDone: stdinDone,
		},
		Request: request,
	}, nil
}

func flattenHeaders(header http.Header) map[string]string {
	result := make(map[string]string, len(header))
	for key, values := range header {
		if len(values) > 0 {
			result[key] = values[0]
		}
	}
	return result
}

// exec.Cmd 不继承隐式代理或 Bun 网络调试输出，避免错误路由和将请求正文写入服务日志。
func environmentWithoutInheritedProxy(environ []string) []string {
	result := make([]string, 0, len(environ))
	for _, entry := range environ {
		key, _, _ := strings.Cut(entry, "=")
		switch strings.ToUpper(key) {
		case "HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "NO_PROXY", "BUN_CONFIG_VERBOSE_FETCH":
			continue
		}
		result = append(result, entry)
	}
	return result
}

func readRunnerPreamble(reader *bufio.Reader) ([]byte, error) {
	var line []byte
	for {
		fragment, err := reader.ReadSlice('\n')
		line = append(line, fragment...)
		if len(line) > 64*1024 {
			return nil, errors.New("上游响应元数据超过64 KiB")
		}
		if err == nil {
			return bytes.TrimSpace(line), nil
		}
		if !errors.Is(err, bufio.ErrBufferFull) {
			return nil, err
		}
	}
}
