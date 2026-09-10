package loadbalancer

import (
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestWeightedRoundRobin_SelectTarget(t *testing.T) {
	rules := map[string][]TargetWeight{
		"/test": {
			{Target: "http://localhost:8081", Weight: 1},
			{Target: "http://localhost:8082", Weight: 2},
		},
	}
	wrr := NewWeightedRoundRobin(rules)

	tests := []struct {
		name    string
		targets []string
		req     *http.Request
		want    string
	}{
		{
			name:    "Empty targets",
			targets: []string{},
			req:     httptest.NewRequest("GET", "/test", nil),
			want:    "",
		},
		{
			name:    "Single target",
			targets: []string{"http://localhost:8081"},
			req:     httptest.NewRequest("GET", "/test", nil),
			want:    "http://localhost:8081",
		},
		{
			name:    "Weighted selection",
			targets: []string{"http://localhost:8081", "http://localhost:8082"},
			req:     httptest.NewRequest("GET", "/test", nil),
			// 平滑 WRR 首轮给各目标加上配置权重后取最大者，权重 2 的 8082 先被选中
			want: "http://localhost:8082", // First call (smooth WRR)
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := wrr.SelectTarget(tt.targets, tt.req)
			if got != tt.want {
				t.Errorf("SelectTarget() = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestWeightedRoundRobin_Distribution(t *testing.T) {
	rules := map[string][]TargetWeight{
		"/test": {
			{Target: "http://localhost:8081", Weight: 1},
			{Target: "http://localhost:8082", Weight: 2},
		},
	}
	wrr := NewWeightedRoundRobin(rules)
	req := httptest.NewRequest("GET", "/test", nil)
	targets := []string{"http://localhost:8081", "http://localhost:8082"}

	counts := make(map[string]int)
	for i := 0; i < 30; i++ {
		target := wrr.SelectTarget(targets, req)
		counts[target]++
	}

	// 检查分布是否接近 1:2
	if counts["http://localhost:8081"] < 8 || counts["http://localhost:8081"] > 12 {
		t.Errorf("Expected ~10 calls to 8081, got %d", counts["http://localhost:8081"])
	}
	if counts["http://localhost:8082"] < 18 || counts["http://localhost:8082"] > 22 {
		t.Errorf("Expected ~20 calls to 8082, got %d", counts["http://localhost:8082"])
	}
}

// TestWeightedRoundRobin_Smoothness 验证平滑加权轮询不会在时间轴上
// 把同一目标连续成块地分配（历史块式实现前 W1 个请求全打第一台）
func TestWeightedRoundRobin_Smoothness(t *testing.T) {
	rules := map[string][]TargetWeight{
		"/test": {
			{Target: "t1", Weight: 50},
			{Target: "t2", Weight: 25},
			{Target: "t3", Weight: 25},
		},
	}
	wrr := NewWeightedRoundRobin(rules)
	req := httptest.NewRequest("GET", "/test", nil)
	targets := []string{"t1", "t2", "t3"}

	// 统计 t1 的最大连续命中次数：块式分配下前 50 次全是 t1，
	// 平滑分配下 t1 占比 1/2，最大连续命中不应超过 2
	maxConsec, consec, prev := 0, 0, ""
	for i := 0; i < 100; i++ {
		got := wrr.SelectTarget(targets, req)
		if got == prev {
			consec++
		} else {
			consec = 1
			prev = got
		}
		if got == "t1" && consec > maxConsec {
			maxConsec = consec
		}
	}
	if maxConsec > 2 {
		t.Errorf("smooth WRR should not serve t1 more than 2 times in a row, got %d", maxConsec)
	}
}
