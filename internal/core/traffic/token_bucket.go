package traffic

import (
	"net/http"
	"sync"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/penwyp/mini-gateway/config"
	"github.com/penwyp/mini-gateway/internal/core/observability"
	"github.com/penwyp/mini-gateway/pkg/logger"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
	uberRatelimit "go.uber.org/ratelimit"
	"go.uber.org/zap"
)

var tokenBucketTracer = otel.Tracer("ratelimit:token-bucket")

// MultiDimensionalTokenBucket 管理多维度限流 sync Map支持并发的map

type MultiDimensionalTokenBucket struct {
	globalLimiter *TokenBucketLimiter
	ipLimiters    sync.Map // map[string]*TokenBucketLimiter
	routeLimiters sync.Map // map[string]*TokenBucketLimiter
	config        *config.Config
	mutex         sync.Mutex
}

type TokenBucketLimiter struct {
	limiter uberRatelimit.Limiter
}

func NewMultiDimensionalTokenBucket(cfg *config.Config) *MultiDimensionalTokenBucket {
	mdt := &MultiDimensionalTokenBucket{
		config: cfg,
	}

	if cfg.Traffic.RateLimit.Enabled {
		mdt.globalLimiter = NewTokenBucketLimiter(cfg.Traffic.RateLimit.QPS, cfg.Traffic.RateLimit.Burst)
	}

	return mdt
}

func NewTokenBucketLimiter(qps, burst int) *TokenBucketLimiter {
	l := &TokenBucketLimiter{
		limiter: uberRatelimit.New(qps, uberRatelimit.WithSlack(burst)),
	}
	logger.Info("TokenBucketLimiter initialized",
		zap.Int("qps", qps),
		zap.Int("burst", burst))
	return l
}

func (tbl *TokenBucketLimiter) Take() time.Time {
	return tbl.limiter.Take()
}

func (mdt *MultiDimensionalTokenBucket) getOrCreateLimiter(dimension, key string, qps, burst int) *TokenBucketLimiter {
	var limiterMap *sync.Map
	if dimension == "ip" {
		limiterMap = &mdt.ipLimiters
	} else if dimension == "route" {
		limiterMap = &mdt.routeLimiters
	}

	if limiter, ok := limiterMap.Load(key); ok {
		return limiter.(*TokenBucketLimiter)
	}

	mdt.mutex.Lock()
	defer mdt.mutex.Unlock()

	if limiter, ok := limiterMap.Load(key); ok {
		return limiter.(*TokenBucketLimiter)
	}

	limiter := NewTokenBucketLimiter(qps, burst)
	limiterMap.Store(key, limiter)
	return limiter
}

// /
func TokenBucketRateLimit() gin.HandlerFunc {
	cfg := config.GetConfig()
	mdt := NewMultiDimensionalTokenBucket(cfg)

	return func(c *gin.Context) {
		if !cfg.Traffic.RateLimit.Enabled {
			c.Next()
			return
		}

		_, span := tokenBucketTracer.Start(c.Request.Context(), "RateLimit.TokenBucket",
			trace.WithAttributes(attribute.String("path", c.Request.URL.Path)))
		defer span.End()

		// 检查全局限流
		if mdt.globalLimiter != nil {
			if !checkLimit(mdt.globalLimiter, c, span, "global", "") {
				return
			}
		}

		// 检查 IP 维度限流：仅当 ip_limits 中存在命中（且启用）的规则时才生效，
		// 不再对所有 IP 硬编码"全局一半"的限额（历史实现完全不读配置表）
		clientIP := c.ClientIP()
		if ipRule, ok := findIPLimit(cfg, clientIP); ok {
			ipLimiter := mdt.getOrCreateLimiter("ip", clientIP, ipRule.QPS, ipRule.Burst)
			if !checkLimit(ipLimiter, c, span, "ip", clientIP) {
				return
			}
		}

		// 检查路由维度限流：规则取自 route_limits 配置表，未命中则跳过该维度
		route := c.Request.URL.Path
		if routeRule, ok := findRouteLimit(cfg, route); ok {
			routeLimiter := mdt.getOrCreateLimiter("route", route, routeRule.QPS, routeRule.Burst)
			if !checkLimit(routeLimiter, c, span, "route", route) {
				return
			}
		}

		span.SetStatus(codes.Ok, "Request allowed by token bucket")
		c.Next()
	}
}

// 检测这个令牌的可用性 拒绝超限的请求
func checkLimit(limiter *TokenBucketLimiter, c *gin.Context, span trace.Span, dimension, key string) bool {
	now := time.Now()
	takeTime := limiter.Take()
	waitDuration := takeTime.Sub(now)

	if waitDuration > 0 {
		logger.Warn("Rate limit exceeded with token bucket",
			zap.String("dimension", dimension),
			zap.String("key", key),
			zap.String("clientIP", c.ClientIP()),
			zap.String("path", c.Request.URL.Path),
			zap.Duration("waitDuration", waitDuration))
		span.SetStatus(codes.Error, "Rate limit exceeded")
		observability.RateLimitRejections.WithLabelValues(c.Request.URL.Path).Inc()

		c.JSON(http.StatusTooManyRequests, gin.H{
			"error":      "Request rate limit exceeded",
			"dimension":  dimension,
			"key":        key,
			"waitTimeMs": waitDuration.Milliseconds(),
		})
		c.Abort()
		return false
	}
	return true
}
