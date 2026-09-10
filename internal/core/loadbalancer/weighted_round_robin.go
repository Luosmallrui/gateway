package loadbalancer

import (
	"net/http"
	"sync"

	"github.com/penwyp/mini-gateway/pkg/logger"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
	"go.uber.org/zap"
)

// wrrTracer 为加权轮询负载均衡模块初始化追踪器
var wrrTracer = otel.Tracer("loadbalancer:weighted-round-robin")

// TargetWeight 定义目标及其关联权重
type TargetWeight struct {
	Target string //目标地址
	Weight int    //权重值
}

func (cb *WeightedRoundRobin) Type() string {
	return "weighted-round-robin"
}

// WeightedRoundRobin 实现加权轮询负载均衡算法
type WeightedRoundRobin struct {
	rules  map[string][]TargetWeight // 预定义的路径到加权目标的映射规则
	states map[string]*wrrState      // 每个路径的运行时状态
	// fallbackCounts 记录"无匹配预定义规则"路径的简单轮询计数器。
	// 历史实现里该计数器只在 state 非 nil 时才递增，state 为 nil 时永远返回 targets[0]，
	// 导致未知路径完全失去轮询能力，这里用独立的 map 修正。
	fallbackCounts map[string]int
	mu             sync.Mutex // 确保状态更新的线程安全
}

// wrrState 保存加权轮询选择的状态
type wrrState struct {
	targets      []string // 目标地址列表
	weights      []int    // 每个目标对应的权重
	totalWeight  int      // 所有权重的总和
	currentCount int      // 请求分发的计数器（兜底轮询场景使用）
	// currentWeights 平滑加权轮询（Nginx smooth WRR）的运行时权重，
	// 与 targets/weights 按下标一一对应
	currentWeights []int
}

// NewWeightedRoundRobin 创建并初始化 WeightedRoundRobin 实例
func NewWeightedRoundRobin(rules map[string][]TargetWeight) *WeightedRoundRobin {
	wrr := &WeightedRoundRobin{
		rules:          rules,
		states:         make(map[string]*wrrState),
		fallbackCounts: make(map[string]int),
	}

	// 根据预定义规则初始化状态
	for path, targetRules := range rules {
		targets := make([]string, len(targetRules))
		weights := make([]int, len(targetRules))
		totalWeight := 0
		for i, rule := range targetRules {
			targets[i] = rule.Target
			weights[i] = rule.Weight
			totalWeight += rule.Weight
		}
		wrr.states[path] = &wrrState{
			targets:        targets,
			weights:        weights,
			totalWeight:    totalWeight,
			currentCount:   -1, // 从 -1 开始，第一次递增后选择索引 0
			currentWeights: make([]int, len(targetRules)), // 平滑 WRR 运行时权重，初始全 0
		}
	}
	logger.Info("WeightedRoundRobin load balancer initialized",
		zap.Int("ruleCount", len(rules)))
	return wrr
}

// SelectTarget 根据加权轮询选择目标，或回退到简单轮询
func (wrr *WeightedRoundRobin) SelectTarget(targets []string, req *http.Request) string {
	wrr.mu.Lock()
	defer wrr.mu.Unlock()

	// 开始追踪负载均衡选择过程
	_, span := wrrTracer.Start(req.Context(), "LoadBalancer.Select",
		trace.WithAttributes(attribute.String("type", wrr.Type())),
		trace.WithAttributes(attribute.Int("target_count", len(targets))))
	defer span.End()

	// 处理边缘情况
	if len(targets) == 0 {
		logger.Warn("No targets available for weighted round-robin selection")
		span.SetAttributes(attribute.String("result", "no targets"))
		return ""
	}
	if len(targets) == 1 {
		target := targets[0]
		span.SetAttributes(attribute.String("selected_target", target))
		logger.Debug("Selected single available target",
			zap.String("target", target))
		return target
	}

	// 尝试使用预定义的加权规则
	path := req.URL.Path
	state, ok := wrr.states[path]
	if ok && len(state.targets) > 0 {
		// 关键修复：只能在调用方传入的候选 targets 范围内选择。
		// 上游代理在灰度发布场景下会先按环境（stable/canary）过滤规则，
		// 再把过滤后的目标列表传进来。历史实现直接使用 state.targets
		// （配置中的完整规则集），完全忽略传入的 targets，导致：
		//   1. 携带 X-Env: canary 的请求可能被转发到 stable 节点；
		//   2. stable 流量在权重轮转到 canary 节点时发生灰度泄漏。
		allowed := make(map[string]struct{}, len(targets))
		for _, t := range targets {
			allowed[t] = struct{}{}
		}

		// 收集"在候选范围内"的规则索引及对应的有效总权重
		var validIdx []int
		effectiveTotal := 0
		for i, target := range state.targets {
			if _, ok := allowed[target]; ok {
				validIdx = append(validIdx, i)
				effectiveTotal += state.weights[i]
			}
		}

		if effectiveTotal > 0 {
			// 平滑加权轮询（Nginx smooth weighted round-robin）：
			// 每轮先给每个候选目标的运行时权重加上其配置权重，
			// 选中运行时权重最大者，再将其运行时权重减去有效总权重。
			// 与历史"块式分配"（前 50 个连续请求全打第一台）相比，
			// 平滑算法把流量在时间轴上均匀摊开，避免后端被打点式冲击。
			//
			// 示例（权重 1:2:3，总权重 6）的选择序列：
			//   t3 t2 t3 t1 t2 t3 | t3 t2 t3 t1 t2 t3 | ...
			// 每个周期内严格按 1:2:3 分配且分布均匀。
			bestIdx := -1
			bestWeight := 0
			for _, i := range validIdx {
				state.currentWeights[i] += state.weights[i]
				if bestIdx == -1 || state.currentWeights[i] > bestWeight {
					bestIdx = i
					bestWeight = state.currentWeights[i]
				}
			}
			state.currentWeights[bestIdx] -= effectiveTotal

			target := state.targets[bestIdx]
			span.SetAttributes(attribute.String("selected_target", target))
			logger.Debug("Selected target using smooth weighted round-robin",
				zap.String("path", path),
				zap.String("target", target),
				zap.Int("weight", state.weights[bestIdx]))
			return target
		}
		// 候选目标与预定义规则无交集（或有效权重为 0）时，
		// 落入下方的简单轮询兜底逻辑
	}

	// 简单轮询兜底：无预定义规则或规则与候选目标无交集时使用
	count := wrr.fallbackCounts[path]
	wrr.fallbackCounts[path] = count + 1
	target := targets[count%len(targets)]
	span.SetAttributes(attribute.String("selected_target", target))
	logger.Debug("Selected target using simple round-robin fallback",
		zap.String("path", path),
		zap.String("target", target))
	return target
}
