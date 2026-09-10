package routing

import (
	"os"
	"strings"

	"github.com/penwyp/mini-gateway/internal/core/routing/proxy"
	internalrouter "github.com/penwyp/mini-gateway/internal/core/routing/router"

	"github.com/gin-gonic/gin"
	"github.com/penwyp/mini-gateway/config"
	"github.com/penwyp/mini-gateway/pkg/logger"
	"go.uber.org/zap"
)

// isRegexPattern 检查路径是否包含正则表达式字符
func isRegexPattern(path string) bool {
	return strings.ContainsAny(path, ".*+?()|[]^$\\")
}

// normalizeEngine 归一化路由引擎名称，兼容常见的书写变体。
// 配置文件中的 engine 字段曾写作 "trie_regex"，而代码只识别 "trie-regexp" /
// "trie_regexp"，导致引擎静默回退为 Gin。统一在此归一化，避免此类拼写漂移。
func normalizeEngine(engine string) string {
	switch strings.ToLower(strings.TrimSpace(engine)) {
	case "trie":
		return "trie"
	case "trie-regexp", "trie_regexp", "trie-regex", "trie_regex":
		return "trie-regexp"
	case "regexp", "regex":
		return "regexp"
	case "gin", "":
		return "gin"
	default:
		return ""
	}
}

// validateRules 验证路由规则与配置的引擎兼容性
func validateRules(cfg *config.Config) {
	engine := normalizeEngine(cfg.Routing.Engine)
	rules := cfg.Routing.Rules

	for path, pathEndpoints := range rules {
		for _, endpoint := range pathEndpoints {
			// 跳过 gRPC 的进一步验证，因其有单独处理
			if endpoint.Protocol == "grpc" {
				continue
			}
			// Trie 引擎不支持正则表达式路径
			if engine == "trie" && isRegexPattern(path) {
				logger.Error("Trie routing engine does not support regular expression paths",
					zap.String("path", path),
					zap.String("hint", "Use 'trie-regexp' or 'regexp' engine for regex support"))
				os.Exit(1)
			}
			// 除 trie-regexp 和 regexp 外的非正则引擎无法处理正则路径
			if isRegexPattern(path) && engine != "trie-regexp" && engine != "regexp" {
				logger.Error("Routing engine incompatible with regular expression path",
					zap.String("engine", engine),
					zap.String("path", path),
					zap.String("hint", "Use 'trie-regexp' or 'regexp' engine for regex support"))
				os.Exit(1)
			}
		}
	}
}

// 工厂模式
// Setup 初始化路由引擎并配置路由规则，包括 gRPC 和 WebSocket 代理
func Setup(protected gin.IRouter, httpProxy *proxy.HTTPProxy, cfg *config.Config) {
	logger.Info("Loading routing rules from configuration",
		zap.Any("rules", cfg.Routing.Rules))
	validateRules(cfg)

	// 根据配置选择并初始化适当的路由引擎（名称先归一化，兼容书写变体）
	engine := normalizeEngine(cfg.Routing.Engine)
	var router internalrouter.Router
	switch engine {
	case "trie":
		router = internalrouter.NewTrieRouter()
		logger.Info("Initialized Trie routing engine")
	case "trie-regexp":
		router = internalrouter.NewTrieRegexpRouter()
		logger.Info("Initialized Trie-Regexp routing engine")
	case "regexp":
		router = internalrouter.NewRegexpRouter(cfg)
		logger.Info("Initialized Regexp routing engine")
	case "gin":
		router = internalrouter.NewGinRouter()
		logger.Info("Initialized Gin routing engine")
	default:
		logger.Warn("Unknown routing engine specified, defaulting to Gin",
			zap.String("engine", cfg.Routing.Engine))
		engine = "gin"
		router = internalrouter.NewGinRouter()
	}

	// 为 gRPC 路由创建分组，使用配置中的前缀。
	// gRPC 保留前缀的原因：transcoding 的对外路径由 proto 注解（如 /api/v2/hello）
	// 固定生成，需要一个 /grpc 命名空间避免与普通 HTTP 路由冲突。
	// 注意该分组在下方 router.Setup 之前创建：Gin 中分组创建时会快照父组的
	// 中间件链，因此 gRPC 路由不会受到 trie 系引擎匹配中间件的影响。
	grpcGroup := protected.Group(cfg.GRPC.Prefix)

	// WebSocket 路由直接按字面路径注册，不再拼接 prefix 分组。
	// 理由（与 Kong/APISIX/Envoy 等主流网关一致）：路由规则中的路径即对外契约，
	// 客户端直连 /ws/chat 即可；协议识别依赖规则里的 protocol: websocket 字段，
	// 隐藏的 prefix 拼接只会让"配置的路径"和"实际可访问的路径"不一致。
	//
	// 注意注册时机：必须在 router.Setup 之前完成。trie/trie-regexp/regexp 引擎
	// 会在 protected 上 Use 一个"匹配不到就 404"的路由匹配中间件，Gin 的 Use
	// 只影响其之后注册的路由，先于 Use 注册的 WebSocket 路由才能绕过该中间件。
	if cfg.WebSocket.Enabled && len(cfg.Routing.GetWebSocketRules()) > 0 {
		wsProxy := proxy.NewWebSocketProxy(cfg)
		wsProxy.SetupWebSocketProxy(protected, cfg)
		logger.Info("WebSocket proxy configured successfully")
	}

	// 配置 HTTP 路由
	router.Setup(protected, httpProxy, cfg)

	// 如果启用且存在规则，配置 gRPC 代理
	if cfg.GRPC.Enabled && len(cfg.Routing.GetGrpcRules()) > 0 {
		proxy.SetupGRPCProxy(cfg, grpcGroup)
	}

	// 为特定引擎中的动态路由注册空处理器
	switch engine {
	case "trie", "trie-regexp", "regexp":
		for p := range cfg.Routing.GetHTTPRules() {
			// 空处理器依赖特定 Router 实现中的中间件
			protected.Any(p, func(c *gin.Context) {})
		}
	}
}
