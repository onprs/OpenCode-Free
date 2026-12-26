package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/exec"
	"os/signal"
	"syscall"
	"time"

	"github.com/onprs/OpenCode-Free/internal/catalog"
	"github.com/onprs/OpenCode-Free/internal/config"
	"github.com/onprs/OpenCode-Free/internal/egress"
	"github.com/onprs/OpenCode-Free/internal/proxy"
	"github.com/onprs/OpenCode-Free/internal/server"
	"github.com/onprs/OpenCode-Free/internal/store"
)

const version = "0.1.1"

func main() {
	cfg, mode, err := config.Load(os.Args[1:])
	if err != nil {
		os.Exit(2)
	}
	if mode == "version" {
		fmt.Printf("OpenCode-Free v%s\n", version)
		return
	}

	logger := initLogger(cfg.LogLevel, cfg.LogFormat)
	slog.SetDefault(logger)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if cfg.UpstreamBunPath != "" {
		resolvedPath, err := exec.LookPath(cfg.UpstreamBunPath)
		if err != nil {
			logger.Warn("未找到 Bun 上游运行时，改用 Go 原生传输", "path", cfg.UpstreamBunPath, "error", err)
			cfg.UpstreamBunPath = ""
		} else {
			cfg.UpstreamBunPath = resolvedPath
			logger.Info("启用 Bun 上游执行器", "path", resolvedPath)
		}
	}

	st := store.New(cfg.StateFile, logger)
	st.Start(ctx)

	egMgr, err := egress.NewManager(cfg, st.SavedRotations(), func(ip string, loc egress.LocationInfo, rotations uint64) {
		st.RecordIPChange(ip, loc.Country, loc.City, loc.Flag, rotations)
	}, logger)
	if err != nil {
		logger.Error("初始化出口管理器失败", "error", err)
		os.Exit(1)
	}
	egMgr.Start(ctx)

	if mode == "rotator" {
		runRotatorOnly(ctx, cfg, egMgr, st, logger)
		return
	}

	cat := catalog.New(
		cfg.ModelsURL,
		cfg.DefaultModel,
		cfg.DefaultModelOverride,
		cfg.ClientChannel,
		cfg.ClientVersion,
		cfg.ClientName,
		cfg.DiscoveryInterval,
		egMgr.CatalogHTTPClient,
		logger,
	)
	cat.Start(ctx)

	px := proxy.NewHandler(cfg, cat, egMgr, st, logger)
	handler := server.NewGatewayHandler(cfg, cat, egMgr, st, px, logger)

	httpSrv := &http.Server{
		Addr:              cfg.ListenAddr,
		Handler:           handler,
		ReadHeaderTimeout: 15 * time.Second,
		IdleTimeout:       120 * time.Second,
	}

	errCh := make(chan error, 1)
	go func() {
		logger.Info("OpenCode-Free 服务已启动",
			"listen", cfg.ListenAddr,
			"dashboard", "http://"+displayHost(cfg.ListenAddr)+"/dashboard",
			"proxy_pool_size", egMgr.ProxyPoolSize(),
			"rotator_available", egMgr.RotatorOnline(),
		)
		if err := httpSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
		close(errCh)
	}()

	select {
	case <-ctx.Done():
		logger.Info("收到停止信号，正在优雅关闭服务...")
	case srvErr := <-errCh:
		if srvErr != nil {
			logger.Error("HTTP 服务异常退出", "error", srvErr)
			_ = st.Flush()
			os.Exit(1)
		}
	}

	shutCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_ = httpSrv.Shutdown(shutCtx)
	_ = st.Flush()
	logger.Info("OpenCode-Free 已安全停止")
}

func runRotatorOnly(ctx context.Context, cfg *config.Config, egMgr *egress.Manager, st *store.Store, logger *slog.Logger) {
	egMgr.SetServingLocalRotatorHTTP(true)
	httpSrv := &http.Server{
		Addr:              cfg.RotatorListenAddr,
		Handler:           server.NewRotatorHandler(cfg, egMgr, st, logger),
		ReadHeaderTimeout: 10 * time.Second,
		IdleTimeout:       60 * time.Second,
	}

	errCh := make(chan error, 1)
	go func() {
		logger.Info("OpenCode-Free 独立轮换节点已启动", "listen", cfg.RotatorListenAddr)
		if err := httpSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
		close(errCh)
	}()

	select {
	case <-ctx.Done():
		logger.Info("收到停止信号，正在关闭轮换节点...")
	case srvErr := <-errCh:
		if srvErr != nil {
			logger.Error("轮换节点监听失败", "error", srvErr)
			os.Exit(1)
		}
	}

	shutCtx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	_ = httpSrv.Shutdown(shutCtx)
	egMgr.CleanupWarpOnExit()
	_ = st.Flush()
}

func initLogger(levelStr, format string) *slog.Logger {
	var lvl slog.Level
	switch levelStr {
	case "DEBUG":
		lvl = slog.LevelDebug
	case "WARN", "WARNING":
		lvl = slog.LevelWarn
	case "ERROR":
		lvl = slog.LevelError
	default:
		lvl = slog.LevelInfo
	}
	opts := &slog.HandlerOptions{Level: lvl}
	if format == "json" {
		return slog.New(slog.NewJSONHandler(os.Stdout, opts))
	}
	return slog.New(slog.NewTextHandler(os.Stdout, opts))
}

func displayHost(listenAddr string) string {
	if len(listenAddr) > 8 && listenAddr[:8] == "0.0.0.0:" {
		return "127.0.0.1:" + listenAddr[8:]
	}
	if len(listenAddr) > 1 && listenAddr[0] == ':' {
		return "127.0.0.1" + listenAddr
	}
	return listenAddr
}
