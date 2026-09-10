package traffic

import (
	"net"
	"strings"

	"github.com/penwyp/mini-gateway/config"
)

// 本文件提供限流维度配置的查找逻辑。
//
// 背景：配置文件支持 traffic.rateLimit.ip_limits（IP 维度）与
// traffic.rateLimit.route_limits（路由维度）两张规则表，但历史上的
// 令牌桶/漏桶中间件完全没有读取这两张表，而是硬编码了
// "IP 限流 = 全局一半、路由限流 = 全局值" 的示例逻辑，导致配置不生效。
// 以下两个查找函数被两种桶算法共用：
//   - 命中且 Enabled=true 的规则 -> 由调用方按规则中的 QPS/Burst 创建维度限流器；
//   - 未命中（或规则被禁用）   -> 返回 false，调用方跳过该维度，仅受全局限流约束。

// findIPLimit 在 ip_limits 中查找与客户端 IP 匹配的限流规则。
// 匹配顺序：
//  1. 精确匹配（key 为具体 IP，如 "192.168.1.100"）；
//  2. CIDR 网段匹配（key 为网段，如 "192.168.1.0/24"）。
//
// 返回命中的规则与是否命中；规则存在但 Enabled=false 时视为未命中。
func findIPLimit(cfg *config.Config, clientIP string) (config.TrafficRateLimit, bool) {
	limits := cfg.Traffic.RateLimit.IPLimits
	if len(limits) == 0 {
		return config.TrafficRateLimit{}, false
	}

	// 1. 精确匹配
	if rule, ok := limits[clientIP]; ok && rule.Enabled {
		return rule, true
	}

	// 2. CIDR 网段匹配
	ip := net.ParseIP(clientIP)
	if ip == nil {
		return config.TrafficRateLimit{}, false
	}
	for key, rule := range limits {
		if !rule.Enabled {
			continue
		}
		_, ipNet, err := net.ParseCIDR(key)
		if err != nil {
			continue // 非 CIDR 形式的 key 在精确匹配阶段已处理
		}
		if ipNet.Contains(ip) {
			return rule, true
		}
	}
	return config.TrafficRateLimit{}, false
}

// findRouteLimit 在 route_limits 中查找与请求路径匹配的限流规则。
// 匹配顺序：
//  1. 精确匹配（key 与请求路径完全一致）；
//  2. 最长前缀匹配（key 为路径前缀，如 "/api/v1" 可命中 "/api/v1/user"）。
//
// 返回命中的规则与是否命中；规则存在但 Enabled=false 时视为未命中。
func findRouteLimit(cfg *config.Config, path string) (config.TrafficRateLimit, bool) {
	limits := cfg.Traffic.RateLimit.RouteLimits
	if len(limits) == 0 {
		return config.TrafficRateLimit{}, false
	}

	// 1. 精确匹配
	if rule, ok := limits[path]; ok && rule.Enabled {
		return rule, true
	}

	// 2. 最长前缀匹配，避免 "/api" 这样的短前缀抢先命中 "/api/v1/user"
	bestLen := -1
	var best config.TrafficRateLimit
	for key, rule := range limits {
		if !rule.Enabled {
			continue
		}
		if strings.HasPrefix(path, key) && len(key) > bestLen {
			bestLen = len(key)
			best = rule
		}
	}
	if bestLen >= 0 {
		return best, true
	}
	return config.TrafficRateLimit{}, false
}
