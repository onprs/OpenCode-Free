package egress

import (
	"context"
	"encoding/binary"
	"io"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/onprs/OpenCode-Free/internal/config"
)

func TestNormalizeProxyURL(t *testing.T) {
	cases := map[string]string{
		"1.2.3.4:8080":                 "http://1.2.3.4:8080",
		"http://1.2.3.4:8080":          "http://1.2.3.4:8080",
		"socks5://user:pass@1.2.3.4:1": "socks5://user:pass@1.2.3.4:1",
	}
	for in, want := range cases {
		got, err := NormalizeProxyURL(in)
		if err != nil || got != want {
			t.Fatalf("NormalizeProxyURL(%q) = (%q, %v), want %q", in, got, err, want)
		}
	}
}

func TestSOCKS5DialerWithAuthAndDomain(t *testing.T) {
	echoLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen echo: %v", err)
	}
	defer echoLn.Close()

	go func() {
		conn, err := echoLn.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		_, _ = io.Copy(conn, conn)
	}()

	echoHost, echoPortStr, _ := net.SplitHostPort(echoLn.Addr().String())
	_ = echoHost

	// 启动一个校验 RFC1929 用户名密码认证与 ATYP=0x03 域名的模拟 SOCKS5 代理
	socksLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen socks: %v", err)
	}
	defer socksLn.Close()

	go func() {
		c, err := socksLn.Accept()
		if err != nil {
			return
		}
		defer c.Close()

		var hdr [2]byte
		_, _ = io.ReadFull(c, hdr[:])
		methods := make([]byte, hdr[1])
		_, _ = io.ReadFull(c, methods)
		_, _ = c.Write([]byte{0x05, 0x02}) // 要求用户名密码认证

		var uHdr [2]byte
		_, _ = io.ReadFull(c, uHdr[:])
		uBuf := make([]byte, uHdr[1])
		_, _ = io.ReadFull(c, uBuf)
		var pLen [1]byte
		_, _ = io.ReadFull(c, pLen[:])
		pBuf := make([]byte, pLen[0])
		_, _ = io.ReadFull(c, pBuf)
		if string(uBuf) != "alice" || string(pBuf) != "secret" {
			_, _ = c.Write([]byte{0x01, 0x01})
			return
		}
		_, _ = c.Write([]byte{0x01, 0x00})

		var reqHdr [4]byte
		_, _ = io.ReadFull(c, reqHdr[:])
		if reqHdr[3] == 0x03 {
			var dLen [1]byte
			_, _ = io.ReadFull(c, dLen[:])
			dBuf := make([]byte, int(dLen[0])+2)
			_, _ = io.ReadFull(c, dBuf)
		}
		// 连接到本地 echo 服务并桥接
		up, err := net.Dial("tcp", "127.0.0.1:"+echoPortStr)
		if err != nil {
			return
		}
		defer up.Close()

		resp := []byte{0x05, 0x00, 0x00, 0x01, 127, 0, 0, 1, 0, 0}
		binary.BigEndian.PutUint16(resp[8:], 1080)
		_, _ = c.Write(resp)

		go func() { _, _ = io.Copy(up, c) }()
		_, _ = io.Copy(c, up)
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	conn, err := dialSOCKS5Context(ctx, socksLn.Addr().String(), "alice", "secret", "example.internal:"+echoPortStr)
	if err != nil {
		t.Fatalf("dialSOCKS5Context failed: %v", err)
	}
	defer conn.Close()

	if _, err := conn.Write([]byte("ping")); err != nil {
		t.Fatalf("write: %v", err)
	}
	var reply [4]byte
	if _, err := io.ReadFull(conn, reply[:]); err != nil || string(reply[:]) != "ping" {
		t.Fatalf("unexpected echo reply %q, err=%v", string(reply[:]), err)
	}
}

func TestProxyPoolQuarantineAndFailover(t *testing.T) {
	dir := t.TempDir()
	proxyFile := filepath.Join(dir, "proxies.txt")
	// 使用 Windows CRLF 换行测试跨平台解析
	content := "# comment\r\n127.0.0.1:8111\r\nsocks5://127.0.0.1:8222\r\n"
	if err := os.WriteFile(proxyFile, []byte(content), 0o644); err != nil {
		t.Fatalf("write proxies.txt: %v", err)
	}

	cfg := &config.Config{
		DataDir:              dir,
		ProxyListFile:        proxyFile,
		RequireOutboundProxy: true,
		WARPEnabled:          false,
	}
	mgr, err := NewManager(cfg, 0, nil, nil)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	if mgr.ProxyPoolSize() != 2 {
		t.Fatalf("expected 2 proxies loaded, got %d", mgr.ProxyPoolSize())
	}

	l1, err := mgr.Acquire("ses_affinity_1", nil)
	if err != nil {
		t.Fatalf("Acquire 1: %v", err)
	}
	firstNode := l1.Node
	l1.Release()

	// 标记首个节点触发每日配额上限，验证下次同会话自动故障转移到第二个节点
	mgr.Report429(firstNode, "quota", nil)
	l2, err := mgr.Acquire("ses_affinity_1", nil)
	if err != nil {
		t.Fatalf("Acquire 2 after quarantine: %v", err)
	}
	if l2.Node.ID == firstNode.ID {
		t.Fatalf("expected quarantined node %s to be skipped", firstNode.ID)
	}
	secondNode := l2.Node
	l2.Release()

	// 第二个节点也耗尽后，在 RequireOutboundProxy=true 下应拒绝裸直连
	mgr.Report429(secondNode, "quota", nil)
	if _, err := mgr.Acquire("ses_affinity_1", nil); err == nil {
		t.Fatalf("expected ErrNoOutboundProxy when all proxies exhausted and RequireOutboundProxy=true")
	}
}
