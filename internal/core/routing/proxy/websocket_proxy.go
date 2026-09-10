package proxy

import (
	"context"
	"net/http"
	"net/url"
	"path"
	"time"

	"github.com/penwyp/mini-gateway/pkg/util"

	"github.com/gin-gonic/gin"
	"github.com/gorilla/websocket"
	"github.com/penwyp/mini-gateway/config"
	"github.com/penwyp/mini-gateway/internal/core/health"
	"github.com/penwyp/mini-gateway/internal/core/loadbalancer"
	"github.com/penwyp/mini-gateway/internal/core/observability"
	"github.com/penwyp/mini-gateway/pkg/logger"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
	"go.uber.org/zap"
)

// websocketTracer 为 WebSocket 代理操作初始化追踪器
var websocketTracer = otel.Tracer("proxy:websocket")

// WebSocketProxy 管理 WebSocket 代理，包括负载均衡
//
// 注意：本结构不再持有"后端连接池"。历史实现用 map[target]*websocket.Conn
// 复用活跃的后端连接，导致多个客户端共享同一条后端连接双向转发——
// 不同客户端的消息会在同一连接上交错（A 的消息可能推送给 B），属于串话 bug。
// 主流网关（Kong/Envoy）对 WebSocket 一律采用"一客户端一后端连接"模型：
// 连接是有状态的帧流，只能在连接建立参数层面复用，不能复用活跃连接本身。
type WebSocketProxy struct {
	lb     loadbalancer.LoadBalancer // 负载均衡器
	dialer websocket.Dialer          // 后端拨号器（复用拨号参数，而非连接）
}

// NewWebSocketProxy 根据配置创建并初始化 WebSocketProxy 实例
func NewWebSocketProxy(cfg *config.Config) *WebSocketProxy {
	lb, err := loadbalancer.NewLoadBalancer(cfg.Routing.LoadBalancer, cfg)
	if err != nil {
		logger.Error("Failed to initialize load balancer",
			zap.String("type", cfg.Routing.LoadBalancer),
			zap.Error(err))
		lb = loadbalancer.NewRoundRobin() // 初始化失败时回退到轮询
	}
	return &WebSocketProxy{
		lb: lb,
		dialer: websocket.Dialer{
			HandshakeTimeout: 10 * time.Second, // 后端握手超时，避免慢后端挂死客户端
		},
	}
}

// SetupWebSocketProxy 根据提供的规则配置 WebSocket 代理路由
func (wp *WebSocketProxy) SetupWebSocketProxy(r gin.IRouter, cfg *config.Config) {
	rules := cfg.Routing.GetWebSocketRules()
	if len(rules) == 0 {
		logger.Info("No WebSocket routing rules found in configuration")
		return
	}

	poolMgr := util.NewPoolManager(cfg)

	upgrader := websocket.Upgrader{
		ReadBufferSize:  1024,
		WriteBufferSize: 1024,
		CheckOrigin: func(r *http.Request) bool {
			return true // 可根据配置调整跨源策略
		},
	}

	for path, targetRules := range rules {
		logger.Info("Setting up WebSocket proxy route",
			zap.String("path", path),
			zap.Any("targets", targetRules))
		r.GET(path, wp.createWebSocketHandler(targetRules, upgrader, cfg, poolMgr))
	}
}

// createWebSocketHandler 创建 WebSocket 连接的处理函数
func (wp *WebSocketProxy) createWebSocketHandler(rules config.RoutingRules, upgrader websocket.Upgrader, cfg *config.Config, poolMgr *util.ObjectPoolManager) gin.HandlerFunc {
	return func(c *gin.Context) {
		// 从 HTTP 请求头中提取追踪上下文
		ctx := otel.GetTextMapPropagator().Extract(c.Request.Context(), propagation.HeaderCarrier(c.Request.Header))
		ctx, connectSpan := websocketTracer.Start(ctx, "WebSocket.Connect",
			trace.WithAttributes(attribute.String("path", c.Request.URL.Path)))
		defer connectSpan.End()

		// 将客户端连接升级为 WebSocket
		clientConn, err := upgrader.Upgrade(c.Writer, c.Request, nil)
		if err != nil {
			connectSpan.RecordError(err)
			connectSpan.SetStatus(codes.Error, "Failed to upgrade connection")
			logger.Error("Failed to upgrade client connection to WebSocket",
				zap.String("path", c.Request.URL.Path),
				zap.Error(err))
			c.JSON(http.StatusInternalServerError, gin.H{"error": "Failed to upgrade to WebSocket"})
			return
		}
		defer clientConn.Close()

		// 跟踪活跃的 WebSocket 连接数
		observability.ActiveWebSocketConnections.Inc()
		defer observability.ActiveWebSocketConnections.Dec()

		// 使用对象池管理器获取目标切片
		targets := poolMgr.GetTargets(len(rules))
		defer poolMgr.PutTargets(targets)

		for _, rule := range rules {
			targets = append(targets, rule.Target)
		}
		// 健康剔除：负载均衡之前先过滤掉被健康检查判定为不可用的后端，
		// 避免把流量继续打向已经故障的节点（全部不可用时返回空，走 503）
		targets = filterHealthyTargets(targets)
		if len(targets) == 0 {
			connectSpan.SetStatus(codes.Error, "No healthy target")
			logger.Warn("No healthy WebSocket target available",
				zap.String("path", c.Request.URL.Path))
			clientConn.WriteMessage(websocket.TextMessage, []byte("No healthy target"))
			return
		}
		target := wp.lb.SelectTarget(targets, c.Request)
		if target == "" {
			connectSpan.SetStatus(codes.Error, "No available target")
			logger.Warn("No available WebSocket target found",
				zap.String("path", c.Request.URL.Path))
			clientConn.WriteMessage(websocket.TextMessage, []byte("No available target"))
			return
		}
		logger.Debug("Selected WebSocket target by load balancer",
			zap.String("target", target))

		// 验证目标是否为有效的 WebSocket URL
		targetURL, err := url.Parse(target)
		if err != nil || (targetURL.Scheme != "ws" && targetURL.Scheme != "wss") {
			health.GetGlobalHealthChecker().UpdateRequestCount(target, false)
			connectSpan.RecordError(err)
			connectSpan.SetStatus(codes.Error, "Invalid backend URL")
			logger.Error("Invalid WebSocket target URL detected",
				zap.String("target", target),
				zap.Error(err))
			clientConn.WriteMessage(websocket.TextMessage, []byte("Invalid target address"))
			return
		}

		// 构造完整的转发目标 URL：按字面路径透传。
		// 主流网关（Kong/APISIX/Nginx）的默认行为即为"配置路径 = 对外路径 =
		// 透传路径"，不再剥离任何前缀；target 自身若带路径前缀则与之拼接。
		originalPath := c.Request.URL.Path

		fullTarget := target
		if originalPath != "" && originalPath != "/" {
			targetURL.Path = path.Join(targetURL.Path, originalPath)
			fullTarget = targetURL.String()
		}
		logger.Debug("Determined final WebSocket forwarding target",
			zap.String("fullTarget", fullTarget))

		// 为当前客户端拨号一条专属的后端连接（一客户端一后端连接）。
		// 同时将追踪上下文（traceparent 等）注入握手请求头，
		// 使后端服务能把 span 挂到网关的调用链上。
		dialHeader := http.Header{}
		otel.GetTextMapPropagator().Inject(ctx, propagation.HeaderCarrier(dialHeader))
		backendConn, _, err := wp.dialer.Dial(fullTarget, dialHeader)
		if err != nil {
			health.GetGlobalHealthChecker().UpdateRequestCount(target, false)
			connectSpan.RecordError(err)
			connectSpan.SetStatus(codes.Error, "Failed to connect to backend")
			logger.Error("Failed to establish backend WebSocket connection",
				zap.String("fullTarget", fullTarget),
				zap.Error(err))
			clientConn.WriteMessage(websocket.TextMessage, []byte("Backend connection failed"))
			return
		}
		defer backendConn.Close() // 客户端会话结束即关闭专属后端连接

		// 双向转发客户端与后端之间的消息
		errCh := make(chan error, 2)
		go wp.forwardMessages(ctx, clientConn, backendConn, "client-to-backend", errCh)
		go wp.forwardMessages(ctx, backendConn, clientConn, "backend-to-client", errCh)

		if err := <-errCh; err != nil {
			health.GetGlobalHealthChecker().UpdateRequestCount(target, false)
			connectSpan.RecordError(err)
			connectSpan.SetStatus(codes.Error, "Message forwarding failed")
			logger.Error("WebSocket message forwarding failed",
				zap.String("path", c.Request.URL.Path),
				zap.String("fullTarget", fullTarget),
				zap.Error(err))
		}
	}
}

// forwardMessages 在两个 WebSocket 连接之间转发消息
func (wp *WebSocketProxy) forwardMessages(ctx context.Context, from, to *websocket.Conn, direction string, errCh chan<- error) {
	for {
		_, span := websocketTracer.Start(ctx, "WebSocket.Message",
			trace.WithAttributes(attribute.String("direction", direction)))
		msgType, msg, err := from.ReadMessage()
		if err != nil {
			span.RecordError(err)
			span.SetStatus(codes.Error, "Failed to read message")
			span.End()
			errCh <- err
			return
		}
		err = to.WriteMessage(msgType, msg)
		if err != nil {
			span.RecordError(err)
			span.SetStatus(codes.Error, "Failed to write message")
			span.End()
			errCh <- err
			return
		}
		span.SetStatus(codes.Ok, "Message forwarded successfully")
		health.GetGlobalHealthChecker().UpdateRequestCount(to.LocalAddr().String(), true)
		span.End()
	}
}

// Close 关闭 WebSocket 代理并释放资源。
// 代理本身不再持有后端连接池（活跃连接随客户端会话生命周期创建与关闭），
// 保留该方法仅为兼容既有调用方。
func (wp *WebSocketProxy) Close() {
	logger.Info("WebSocket proxy closed successfully")
}

// filterHealthyTargets 过滤掉被健康检查判定为不可用的目标。
// 全部不可用或健康检查器未初始化时返回原列表语义由调用方处理：
// 这里在全部不可用时返回空切片，由调用方决定返回 503。
func filterHealthyTargets(targets []string) []string {
	checker := health.GetGlobalHealthChecker()
	if checker == nil {
		return targets // 健康检查未启用时 fail-open，不过滤
	}
	healthy := targets[:0] // 复用底层数组，仅保留健康目标
	for _, t := range targets {
		if checker.IsHealthy(t) {
			healthy = append(healthy, t)
		}
	}
	return healthy
}
