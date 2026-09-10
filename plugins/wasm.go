package plugins

import (
	"context"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"

	"github.com/gin-gonic/gin"
	"github.com/penwyp/mini-gateway/config"
	"github.com/penwyp/mini-gateway/pkg/logger"
	"github.com/tetratelabs/wazero"
	"github.com/tetratelabs/wazero/api"
	"github.com/tetratelabs/wazero/imports/wasi_snapshot_preview1"
	"go.uber.org/zap"
)

// 本文件实现 WASM 插件体系（wazero 运行时），替代/补充 Go 原生 .so 插件。
//
// 为什么用 WASM：Go 原生 -buildmode=plugin 要求插件与主程序 toolchain
// 完全一致、且 Windows 根本不支持（本项目已踩坑）。WASM 是 Envoy/APISIX
// 采用的插件沙箱路线：语言无关、崩溃不拖垮宿主、跨平台。
//
// Guest ABI（与示例插件 plugins/wasm/examples/pathguard 对应）：
//   - 构建方式：GOOS=wasip1 GOARCH=wasm go build -buildmode=c-shared
//     （reactor 模式，宿主先调用 _initialize 完成 Go runtime 初始化）；
//   - 导出 get_buf() i32：返回 guest 内存中一个 >= 1024 字节缓冲区的指针；
//   - 导出 on_request(path_len i32) i32：宿主把请求路径写入缓冲区后调用，
//     返回 0 表示放行，非 0 表示以该值作为 HTTP 状态码拒绝请求。
//
// 并发模型：wazero 模块实例不是并发安全的，每个插件实例配一把互斥锁，
// 请求串行通过该插件（Kong 的 WASM 插件同样是每 worker 单实例串行执行）。

// wasmPathMax 写入 guest 缓冲区的路径最大长度
const wasmPathMax = 1024

// wasmPlugin 一个已加载的 WASM 插件实例
type wasmPlugin struct {
	name      string
	module    api.Module
	onRequest api.Function
	getBuf    api.Function
	mu        sync.Mutex // 串行化对实例的调用
}

// wasmRuntime 是进程级共享的 wazero 运行时（编译缓存复用）
var wasmRuntime wazero.Runtime

// LoadWasmPlugins 扫描配置的 WASM 插件目录，为每个 .wasm 文件注册一个全局中间件
func LoadWasmPlugins(r gin.IRouter, cfg *config.Config) {
	if !cfg.Plugin.Wasm.Enabled {
		return
	}
	dir := cfg.Plugin.Wasm.Dir
	if dir == "" {
		logger.Warn("WASM plugin directory not configured, skipping WASM plugin loading")
		return
	}

	files, err := os.ReadDir(dir)
	if err != nil {
		if os.IsNotExist(err) {
			logger.Warn("WASM plugin directory does not exist, skipping", zap.String("dir", dir))
			return
		}
		logger.Error("Failed to read WASM plugin directory", zap.String("dir", dir), zap.Error(err))
		return
	}

	for _, file := range files {
		if file.IsDir() || !strings.HasSuffix(file.Name(), ".wasm") {
			continue
		}
		p, err := loadWasmPlugin(filepath.Join(dir, file.Name()))
		if err != nil {
			logger.Error("Failed to load WASM plugin",
				zap.String("file", file.Name()), zap.Error(err))
			continue
		}
		r.Use(p.middleware())
		logger.Info("WASM plugin loaded", zap.String("name", p.name))
	}
}

// loadWasmPlugin 编译并实例化一个 WASM 插件
func loadWasmPlugin(path string) (*wasmPlugin, error) {
	bin, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}

	ctx := context.Background()
	if wasmRuntime == nil {
		wasmRuntime = wazero.NewRuntime(ctx)
		// 提供 wasip1 宿主能力（Go guest 的 runtime 初始化依赖）
		wasi_snapshot_preview1.MustInstantiate(ctx, wasmRuntime)
	}

	compiled, err := wasmRuntime.CompileModule(ctx, bin)
	if err != nil {
		return nil, fmt.Errorf("compile wasm: %w", err)
	}

	// 以 _initialize 启动（reactor 模式）：完成 Go runtime 初始化后，
	// wasmexport 导出的函数才可被宿主反复调用
	mod, err := wasmRuntime.InstantiateModule(ctx, compiled,
		wazero.NewModuleConfig().WithStartFunctions("_initialize").WithName(path))
	if err != nil {
		return nil, fmt.Errorf("instantiate wasm: %w", err)
	}

	p := &wasmPlugin{
		name:      strings.TrimSuffix(filepath.Base(path), ".wasm"),
		module:    mod,
		onRequest: mod.ExportedFunction("on_request"),
		getBuf:    mod.ExportedFunction("get_buf"),
	}
	if p.onRequest == nil || p.getBuf == nil {
		mod.Close(ctx)
		return nil, fmt.Errorf("wasm plugin must export get_buf and on_request")
	}
	return p, nil
}

// middleware 生成该插件的 Gin 中间件
func (p *wasmPlugin) middleware() gin.HandlerFunc {
	return func(c *gin.Context) {
		path := c.Request.URL.Path
		if len(path) > wasmPathMax {
			path = path[:wasmPathMax]
		}

		// wazero 实例非并发安全，串行执行
		p.mu.Lock()
		defer p.mu.Unlock()

		bufRes, err := p.getBuf.Call(c.Request.Context())
		if err != nil {
			// 插件异常时 fail-open：插件是增强能力，不应拖垮业务流量
			logger.Error("WASM plugin get_buf failed, failing open",
				zap.String("plugin", p.name), zap.Error(err))
			c.Next()
			return
		}
		if !p.module.Memory().Write(uint32(bufRes[0]), []byte(path)) {
			logger.Error("WASM plugin memory write failed, failing open",
				zap.String("plugin", p.name))
			c.Next()
			return
		}
		res, err := p.onRequest.Call(c.Request.Context(), uint64(len(path)))
		if err != nil {
			logger.Error("WASM plugin on_request failed, failing open",
				zap.String("plugin", p.name), zap.Error(err))
			c.Next()
			return
		}

		if code := int(res[0]); code != 0 {
			if code < 400 || code > 599 {
				code = http.StatusForbidden // 非法状态码统一按 403 处理
			}
			logger.Warn("Request denied by WASM plugin",
				zap.String("plugin", p.name),
				zap.String("path", c.Request.URL.Path),
				zap.Int("statusCode", code))
			c.AbortWithStatusJSON(code, gin.H{
				"error":  "request denied by wasm plugin",
				"plugin": p.name,
			})
			return
		}
		c.Next()
	}
}
