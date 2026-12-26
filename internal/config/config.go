package config

import (
	"flag"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

// Config 集中管理网关运行期配置。
type Config struct {
	ListenAddr               string
	RotatorListenAddr        string
	DataDir                  string
	StateFile                string
	ProxyListFile            string
	WorkdirProxyFile         string
	ProxyList                []string
	CustomOutboundProxy      string
	RequireOutboundProxy     bool
	APIAuthKey               string
	OpenCodeTargetBase       string
	ChatCompletionsURL       string
	ResponsesURL             string
	AnthropicMessagesURL     string
	ModelsURL                string
	DefaultModel             string
	DefaultModelOverride     string
	DiscoveryInterval        time.Duration
	StreamTimeout            time.Duration
	ClientChannel            string
	ClientVersion            string
	ClientName               string
	Workspace                string
	TLSCompatMode            bool
	UpstreamBunPath          string
	WARPEnabled              bool
	WARPProxyAddr            string
	WARPRotatorURL           string
	RotatorToken             string
	RotateOn429              bool
	RotateCooldown           time.Duration
	PeriodicRotationInterval time.Duration
	DrainTimeout             time.Duration
	CORSAllowOrigins         []string
	MaxBodyBytes             int64
	LogLevel                 string
	LogFormat                string
	InDocker                 bool
}

// Load 从环境变量与可选命令行参数加载配置。
func Load(args []string) (*Config, string, error) {
	mode := "serve"
	if len(args) > 0 && !strings.HasPrefix(args[0], "-") {
		switch args[0] {
		case "serve", "rotator", "version":
			mode = args[0]
			args = args[1:]
		}
	}

	inDocker := fileExists("/.dockerenv")

	defaultDataDir := filepath.Clean("data")
	if inDocker {
		defaultDataDir = "/app/data"
	}
	dataDirEnv := envString("DATA_DIR", defaultDataDir)

	defaultPort := envString("PORT", "8000")
	defaultHost := "127.0.0.1"
	if inDocker {
		defaultHost = "0.0.0.0"
	}
	defaultListen := envString("LISTEN_ADDR", defaultHost+":"+defaultPort)
	defaultRotatorListen := envString("ROTATOR_LISTEN_ADDR", defaultHost+":8001")

	fs := flag.NewFlagSet("opencode-free", flag.ContinueOnError)
	listenAddr := fs.String("listen", defaultListen, "代理服务监听地址")
	rotatorListenAddr := fs.String("rotator-listen", defaultRotatorListen, "独立轮换服务监听地址")
	dataDir := fs.String("data-dir", dataDirEnv, "数据与状态快照存储目录")
	proxyFile := fs.String("proxy-file", envString("PROXY_LIST_FILE", ""), "代理池文件路径")
	apiKey := fs.String("api-key", envString("API_AUTH_KEY", ""), "可选下游 API 访问密钥")
	defaultModel := fs.String("default-model", envString("DEFAULT_MODEL", "big-pickle"), "默认回退免费模型")
	warpProxy := fs.String("warp-proxy", envString("WARP_PROXY_ADDR", "127.0.0.1:40000"), "本地 WARP SOCKS5 代理地址")
	tlsCompat := fs.Bool("tls-compat", envBool("TLS_COMPAT_MODE", false), "启用 HTTP/1.1 与 TLS 1.2 兼容密码套件模式")
	upstreamBunPath := fs.String("upstream-bun", envString("UPSTREAM_BUN_PATH", "bun"), "上游 Bun 运行时路径；空字符串使用 Go 原生传输")
	logLevel := fs.String("log-level", envString("LOG_LEVEL", "INFO"), "日志级别 (DEBUG, INFO, WARN, ERROR)")
	logFormat := fs.String("log-format", envString("LOG_FORMAT", "text"), "日志格式 (text, json)")

	if err := fs.Parse(args); err != nil {
		return nil, mode, err
	}

	cleanDataDir := filepath.Clean(*dataDir)
	resolvedProxyFile := strings.TrimSpace(*proxyFile)
	if resolvedProxyFile == "" {
		resolvedProxyFile = filepath.Join(cleanDataDir, "proxies.txt")
	} else {
		resolvedProxyFile = filepath.Clean(resolvedProxyFile)
	}

	stateFile := envString("STATE_FILE", "")
	if stateFile == "" {
		stateFile = filepath.Join(cleanDataDir, "state.json")
	} else {
		stateFile = filepath.Clean(stateFile)
	}

	targetBase := strings.TrimRight(envString("OPENCODE_ZEN_TARGET_BASE", "https://opencode.ai/inference/openai/v1"), "/")

	cfg := &Config{
		ListenAddr:               strings.TrimSpace(*listenAddr),
		RotatorListenAddr:        strings.TrimSpace(*rotatorListenAddr),
		DataDir:                  cleanDataDir,
		StateFile:                stateFile,
		ProxyListFile:            resolvedProxyFile,
		WorkdirProxyFile:         filepath.Clean("proxies.txt"),
		ProxyList:                splitCSV(os.Getenv("PROXY_LIST")),
		CustomOutboundProxy:      strings.TrimSpace(os.Getenv("CUSTOM_OUTBOUND_PROXY")),
		RequireOutboundProxy:     envBool("REQUIRE_OUTBOUND_PROXY", false),
		APIAuthKey:               strings.TrimSpace(*apiKey),
		OpenCodeTargetBase:       targetBase,
		ChatCompletionsURL:       targetBase + "/chat/completions",
		ResponsesURL:             targetBase + "/responses",
		AnthropicMessagesURL:     strings.TrimSpace(envString("OPENCODE_ANTHROPIC_URL", "https://opencode.ai/inference/anthropic/v1/messages")),
		ModelsURL:                strings.TrimSpace(envString("OPENCODE_MODELS_URL", "https://opencode.ai/inference/v1/models")),
		DefaultModel:             strings.TrimSpace(*defaultModel),
		DefaultModelOverride:     strings.TrimSpace(os.Getenv("OPENCODE_DEFAULT_MODEL")),
		DiscoveryInterval:        time.Duration(envInt("MODEL_DISCOVERY_INTERVAL", 300)) * time.Second,
		StreamTimeout:            time.Duration(envInt("STREAM_TIMEOUT", 600)) * time.Second,
		ClientChannel:            envString("OPENCODE_CLIENT_CHANNEL", "latest"),
		ClientVersion:            envString("OPENCODE_CLIENT_VERSION", "2.5.1"),
		ClientName:               envString("OPENCODE_CLIENT_NAME", "cli"),
		Workspace:                envString("OPENCODE_FREE_WORKSPACE", "/workspace"),
		TLSCompatMode:            *tlsCompat,
		UpstreamBunPath:          strings.TrimSpace(*upstreamBunPath),
		WARPEnabled:              envBool("WARP_ENABLED", true),
		WARPProxyAddr:            strings.TrimSpace(*warpProxy),
		WARPRotatorURL:           strings.TrimRight(strings.TrimSpace(os.Getenv("WARP_ROTATOR_URL")), "/"),
		RotatorToken:             strings.TrimSpace(os.Getenv("ROTATOR_TOKEN")),
		RotateOn429:              envBool("ROTATE_ON_429", true),
		RotateCooldown:           time.Duration(envInt("ROTATE_ON_429_COOLDOWN", 30)) * time.Second,
		PeriodicRotationInterval: time.Duration(envInt("WARP_ROTATION_INTERVAL", 0)) * time.Second,
		DrainTimeout:             time.Duration(envInt("STREAM_DRAIN_TIMEOUT", 45)) * time.Second,
		CORSAllowOrigins:         splitCSV(os.Getenv("CORS_ALLOW_ORIGINS")),
		MaxBodyBytes:             int64(envInt("MAX_BODY_BYTES", 4*1024*1024)),
		LogLevel:                 strings.ToUpper(strings.TrimSpace(*logLevel)),
		LogFormat:                strings.ToLower(strings.TrimSpace(*logFormat)),
		InDocker:                 inDocker,
	}

	if cfg.DiscoveryInterval < 10*time.Second {
		cfg.DiscoveryInterval = 10 * time.Second
	}
	if cfg.StreamTimeout < 10*time.Second {
		cfg.StreamTimeout = 10 * time.Second
	}
	if cfg.MaxBodyBytes <= 0 {
		cfg.MaxBodyBytes = 4 * 1024 * 1024
	}
	return cfg, mode, nil
}

func envString(key, fallback string) string {
	val := strings.TrimSpace(os.Getenv(key))
	if val == "" {
		return fallback
	}
	return val
}

func envInt(key string, fallback int) int {
	val := strings.TrimSpace(os.Getenv(key))
	if val == "" {
		return fallback
	}
	n, err := strconv.Atoi(val)
	if err != nil {
		return fallback
	}
	return n
}

func envBool(key string, fallback bool) bool {
	val := strings.ToLower(strings.TrimSpace(os.Getenv(key)))
	if val == "" {
		return fallback
	}
	switch val {
	case "1", "true", "yes", "on":
		return true
	case "0", "false", "no", "off":
		return false
	default:
		return fallback
	}
}

func splitCSV(raw string) []string {
	if strings.TrimSpace(raw) == "" {
		return nil
	}
	parts := strings.Split(raw, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		trimmed := strings.TrimSpace(p)
		if trimmed != "" {
			out = append(out, trimmed)
		}
	}
	return out
}

func fileExists(path string) bool {
	_, err := os.Stat(path)
	return err == nil
}
