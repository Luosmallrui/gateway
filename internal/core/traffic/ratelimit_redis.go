package traffic

import (
	"context"
	"fmt"
	"net/http"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/penwyp/mini-gateway/config"
	"github.com/penwyp/mini-gateway/internal/core/observability"
	"github.com/penwyp/mini-gateway/pkg/cache"
	"github.com/penwyp/mini-gateway/pkg/logger"
	"github.com/redis/go-redis/v9"
	"go.opentelemetry.io/otel"
	"go.uber.org/zap"
)

// 本文件实现基于 Redis 的分布式限流。
//
// 背景：令牌桶/漏桶两种本地算法都是单实例内存态——网关多实例部署时
// 各限各的，全局限额会被放大 N 倍。本实现把计数收敛到 Redis，
// 所有实例共享同一份计数，从而达到全局精确的限流效果（Kong/APISIX
// 的 redis 限流插件也是同一思路）。
//
// 算法：固定窗口计数（fixed window counter）。
//   - 键：mg:ratelimit:{维度}:{维度key}:{Unix秒}，每秒一个窗口；
//   - 阈值：burst > 0 时取 burst，否则取 qps；
//   - 通过 Lua 脚本保证 INCR + EXPIRE 的原子性，避免并发下
//     "计数已加但过期时间没设上"导致的键泄漏。
//
// 降级策略：Redis 不可用（Client 为 nil 或调用出错）时 fail-open
// 放行并记录 Warn——限流是保护措施，不应因 Redis 故障演变成全站拒绝服务。

// redisTracer 为分布式限流初始化追踪器
var redisTracer = otel.Tracer("ratelimit:redis")

// redisRateLimitScript 原子地执行"窗口计数 + 首次设置过期"
var redisRateLimitScript = redis.NewScript(`
local current = redis.call('INCR', KEYS[1])
if current == 1 then
  redis.call('EXPIRE', KEYS[1], ARGV[1])
end
if current > tonumber(ARGV[2]) then
  return 0
end
return 1
`)

// redisAllow 检查指定维度的计数是否超过限额，未超过返回 true
func redisAllow(ctx context.Context, dimension, key string, qps, burst int) bool {
	if cache.Client == nil {
		// 网关处于无 Redis 降级模式时，分布式限流自动失效（fail-open）
		return true
	}

	limit := burst
	if limit <= 0 {
		limit = qps
	}
	windowKey := fmt.Sprintf("mg:ratelimit:%s:%s:%d", dimension, key, time.Now().Unix())

	result, err := redisRateLimitScript.Run(ctx, cache.Client, []string{windowKey}, 2, limit).Int()
	if err != nil {
		logger.Warn("Redis rate limit check failed, failing open",
			zap.String("dimension", dimension),
			zap.String("key", key),
			zap.Error(err))
		return true // fail-open：Redis 故障时不阻塞业务流量
	}
	return result == 1
}

// redisReject 返回分布式限流的拒绝响应
func redisReject(c *gin.Context, dimension, key string, qps, burst int) {
	logger.Warn("Rate limit exceeded (redis distributed)",
		zap.String("dimension", dimension),
		zap.String("key", key),
		zap.String("clientIP", c.ClientIP()),
		zap.String("path", c.Request.URL.Path))
	observability.RateLimitRejections.WithLabelValues(c.Request.URL.Path).Inc()
	c.JSON(http.StatusTooManyRequests, gin.H{
		"error":     "Request rate limit exceeded",
		"algorithm": "redis",
		"dimension": dimension,
		"key":       key,
		"qps":       qps,
		"burst":     burst,
	})
	c.Abort()
}

// RedisRateLimit 分布式限流中间件（algorithm: redis 时启用）。
// 维度优先级与本地算法一致：全局 -> IP -> 路由，任一超限即拒绝。
func RedisRateLimit() gin.HandlerFunc {
	cfg := config.GetConfig()

	return func(c *gin.Context) {
		if !cfg.Traffic.RateLimit.Enabled {
			c.Next()
			return
		}

		ctx, span := redisTracer.Start(c.Request.Context(), "RateLimit.Redis")
		defer span.End()

		// 全局限流
		global := cfg.Traffic.RateLimit
		if !redisAllow(ctx, "global", "all", global.QPS, global.Burst) {
			redisReject(c, "global", "", global.QPS, global.Burst)
			return
		}

		// IP 维度限流（命中 ip_limits 配置时）
		clientIP := c.ClientIP()
		if ipRule, ok := findIPLimit(cfg, clientIP); ok {
			if !redisAllow(ctx, "ip", clientIP, ipRule.QPS, ipRule.Burst) {
				redisReject(c, "ip", clientIP, ipRule.QPS, ipRule.Burst)
				return
			}
		}

		// 路由维度限流（命中 route_limits 配置时）
		route := c.Request.URL.Path
		if routeRule, ok := findRouteLimit(cfg, route); ok {
			if !redisAllow(ctx, "route", route, routeRule.QPS, routeRule.Burst) {
				redisReject(c, "route", route, routeRule.QPS, routeRule.Burst)
				return
			}
		}

		c.Next()
	}
}
