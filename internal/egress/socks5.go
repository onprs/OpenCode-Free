package egress

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"strconv"
	"time"
)

// dialSOCKS5Context 使用纯标准库实现支持 Context 超时取消与账密认证的 SOCKS5/SOCKS5h 拨号（远端域名解析）。
func dialSOCKS5Context(ctx context.Context, proxyAddr, username, password, targetAddr string) (net.Conn, error) {
	host, portStr, err := net.SplitHostPort(targetAddr)
	if err != nil {
		return nil, fmt.Errorf("invalid target address %q: %w", targetAddr, err)
	}
	portNum, err := strconv.Atoi(portStr)
	if err != nil || portNum < 1 || portNum > 65535 {
		return nil, fmt.Errorf("invalid target port %q", portStr)
	}

	dialer := net.Dialer{
		Timeout:   10 * time.Second,
		KeepAlive: 30 * time.Second,
	}
	conn, err := dialer.DialContext(ctx, "tcp", proxyAddr)
	if err != nil {
		return nil, err
	}

	deadline := time.Now().Add(15 * time.Second)
	if ctxDeadline, ok := ctx.Deadline(); ok && ctxDeadline.Before(deadline) {
		deadline = ctxDeadline
	}
	_ = conn.SetDeadline(deadline)

	stopCancel := context.AfterFunc(ctx, func() {
		_ = conn.SetDeadline(time.Now())
	})
	defer stopCancel()

	if err := socks5Handshake(conn, username, password, host, uint16(portNum)); err != nil {
		_ = conn.Close()
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, err
	}

	_ = conn.SetDeadline(time.Time{})
	return conn, nil
}

func socks5Handshake(conn net.Conn, username, password, host string, port uint16) error {
	hasAuth := username != "" || password != ""
	var greet []byte
	if hasAuth {
		greet = []byte{0x05, 0x02, 0x00, 0x02}
	} else {
		greet = []byte{0x05, 0x01, 0x00}
	}
	if _, err := conn.Write(greet); err != nil {
		return err
	}

	var methodResp [2]byte
	if _, err := io.ReadFull(conn, methodResp[:]); err != nil {
		return err
	}
	if methodResp[0] != 0x05 {
		return fmt.Errorf("unexpected SOCKS version %d", methodResp[0])
	}

	switch methodResp[1] {
	case 0x00:
		// 无需认证
	case 0x02:
		if !hasAuth {
			return errors.New("SOCKS5 proxy requires username/password authentication")
		}
		if len(username) > 255 || len(password) > 255 {
			return errors.New("SOCKS5 credentials exceed 255 bytes")
		}
		authReq := make([]byte, 0, 3+len(username)+len(password))
		authReq = append(authReq, 0x01, byte(len(username)))
		authReq = append(authReq, username...)
		authReq = append(authReq, byte(len(password)))
		authReq = append(authReq, password...)
		if _, err := conn.Write(authReq); err != nil {
			return err
		}
		var authResp [2]byte
		if _, err := io.ReadFull(conn, authResp[:]); err != nil {
			return err
		}
		if authResp[1] != 0x00 {
			return errors.New("SOCKS5 authentication rejected")
		}
	default:
		return fmt.Errorf("SOCKS5 proxy returned unsupported auth method 0x%02x", methodResp[1])
	}

	req := make([]byte, 0, 7+len(host))
	req = append(req, 0x05, 0x01, 0x00)
	if ip := net.ParseIP(host); ip != nil {
		if ip4 := ip.To4(); ip4 != nil {
			req = append(req, 0x01)
			req = append(req, ip4...)
		} else {
			req = append(req, 0x04)
			req = append(req, ip.To16()...)
		}
	} else {
		if len(host) > 255 {
			return errors.New("SOCKS5 target hostname exceeds 255 bytes")
		}
		req = append(req, 0x03, byte(len(host)))
		req = append(req, host...)
	}
	var portBytes [2]byte
	binary.BigEndian.PutUint16(portBytes[:], port)
	req = append(req, portBytes[:]...)

	if _, err := conn.Write(req); err != nil {
		return err
	}

	var respHdr [4]byte
	if _, err := io.ReadFull(conn, respHdr[:]); err != nil {
		return err
	}
	if respHdr[0] != 0x05 {
		return fmt.Errorf("invalid SOCKS5 connect response version %d", respHdr[0])
	}
	if respHdr[1] != 0x00 {
		return fmt.Errorf("SOCKS5 connect failed with reply code 0x%02x", respHdr[1])
	}

	// 排空代理返回的绑定地址与端口字段
	var skipLen int
	switch respHdr[3] {
	case 0x01:
		skipLen = 4 + 2
	case 0x04:
		skipLen = 16 + 2
	case 0x03:
		var domainLen [1]byte
		if _, err := io.ReadFull(conn, domainLen[:]); err != nil {
			return err
		}
		skipLen = int(domainLen[0]) + 2
	default:
		return fmt.Errorf("unknown SOCKS5 address type 0x%02x", respHdr[3])
	}

	var discard [260]byte
	if _, err := io.ReadFull(conn, discard[:skipLen]); err != nil {
		return err
	}
	return nil
}
