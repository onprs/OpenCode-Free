package egress

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func testBunTransport(t *testing.T, mode string) *UpstreamTransport {
	t.Helper()
	t.Setenv("BUN_HELPER_MODE", mode)
	executable := filepath.Join(t.TempDir(), "bun-stub.exe")
	build := exec.Command("go", "build", "-o", executable, "./testdata/bun_stub.go")
	if output, err := build.CombinedOutput(); err != nil {
		t.Fatalf("构建独立桥接测试桩失败: %v: %s", err, output)
	}
	transport, err := NewUpstreamTransport("http://127.0.0.1:7897", false, executable)
	if err != nil {
		t.Fatalf("NewUpstreamTransport: %v", err)
	}
	return transport
}

func TestBunTransportPreservesBufferedStreamAndRequest(t *testing.T) {
	transport := testBunTransport(t, "stream")
	request, err := http.NewRequest(http.MethodPost, "https://upstream.example/v1/chat/completions", strings.NewReader("payload-\u4f60\u597d"))
	if err != nil {
		t.Fatal(err)
	}
	request.Header.Set("x-opencode-request", "msg_aaaaaaaaaaaa1234567890abcd")
	response, err := transport.RoundTrip(request)
	if err != nil {
		t.Fatalf("RoundTrip: %v", err)
	}
	body, err := io.ReadAll(response.Body)
	if err != nil {
		t.Fatalf("ReadAll: %v", err)
	}
	if err := response.Body.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if response.StatusCode != http.StatusOK || response.Header.Get("content-type") != "text/event-stream" {
		t.Fatalf("response = %+v", response)
	}
	if got, want := string(body), "data: first\n\ndata: [DONE]\n\n"; got != want {
		t.Fatalf("stream corrupted\ngot:  %q\nwant: %q", got, want)
	}
}

func TestBunTransportCancellationReapsBlockedProcess(t *testing.T) {
	transport := testBunTransport(t, "hang")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, "https://upstream.example/v1/chat/completions", strings.NewReader("payload-\u4f60\u597d"))
	if err != nil {
		t.Fatal(err)
	}
	request.Header.Set("x-opencode-request", "msg_aaaaaaaaaaaa1234567890abcd")
	response, err := transport.RoundTrip(request)
	if err != nil {
		t.Fatalf("RoundTrip: %v", err)
	}
	cancel()
	started := time.Now()
	if err := response.Body.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if elapsed := time.Since(started); elapsed > 3*time.Second {
		t.Fatalf("取消后进程回收耗时 %v", elapsed)
	}
}

func TestBunTransportEnforcesHeaderDeadline(t *testing.T) {
	transport := testBunTransport(t, "wait_header")
	transport.responseHeaderTimeout = 150 * time.Millisecond
	request, err := http.NewRequest(http.MethodPost, "https://upstream.example/v1/chat/completions", strings.NewReader("payload-\u4f60\u597d"))
	if err != nil {
		t.Fatal(err)
	}
	request.Header.Set("x-opencode-request", "msg_aaaaaaaaaaaa1234567890abcd")
	started := time.Now()
	_, err = transport.RoundTrip(request)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("应返回响应头超时，实际为 %v", err)
	}
	if elapsed := time.Since(started); elapsed > 3*time.Second {
		t.Fatalf("超时后子进程回收耗时 %v", elapsed)
	}
}

func TestBunTransportHonorsTLSCompat(t *testing.T) {
	tlsVersion := make(chan uint16, 1)
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		tlsVersion <- r.TLS.Version
		_, _ = w.Write([]byte("native"))
	}))
	defer server.Close()

	transport, err := NewUpstreamTransport("", true, "unused-bun-runner")
	if err != nil {
		t.Fatalf("NewUpstreamTransport: %v", err)
	}
	certificates := x509.NewCertPool()
	certificates.AddCert(server.Certificate())
	transport.native.TLSClientConfig.RootCAs = certificates
	request, err := http.NewRequest(http.MethodPost, server.URL, nil)
	if err != nil {
		t.Fatal(err)
	}
	response, err := transport.RoundTrip(request)
	if err != nil {
		t.Fatalf("兼容TLS连接失败: %v", err)
	}
	body, err := io.ReadAll(response.Body)
	if err != nil {
		t.Fatalf("读取原生响应失败: %v", err)
	}
	_ = response.Body.Close()
	if got := <-tlsVersion; got != tls.VersionTLS12 {
		t.Fatalf("兼容模式使用TLS版本 %x", got)
	}
	if string(body) != "native" {
		t.Fatalf("兼容模式未走原生传输: %q", body)
	}
}

func TestLimitedErrorBufferConsumesEntireInput(t *testing.T) {
	buffer := &limitedErrorBuffer{}
	input := bytes.Repeat([]byte("x"), 12*1024)
	written, err := buffer.Write(input)
	if err != nil || written != len(input) {
		t.Fatalf("截断缓存不能造成短写: n=%d err=%v", written, err)
	}
	if buffer.buf.Len() != 8192 {
		t.Fatalf("缓存长度=%d", buffer.buf.Len())
	}
	if written, err = buffer.Write(input); err != nil || written != len(input) {
		t.Fatalf("缓存已满后的消费长度错误: n=%d err=%v", written, err)
	}
}

func TestEnvironmentWithoutInheritedProxy(t *testing.T) {
	actual := environmentWithoutInheritedProxy([]string{
		"HTTP_PROXY=http://inherited.invalid", "https_proxy=http://other.invalid",
		"NO_PROXY=localhost", "BUN_CONFIG_VERBOSE_FETCH=curl", "CUSTOM_SETTING=kept",
	})
	if strings.Join(actual, ",") != "CUSTOM_SETTING=kept" {
		t.Fatalf("继承代理未被移除: %v", actual)
	}
}
