// pathguard 是一个示例 WASM 插件：按路径前缀拦截请求。
//
// 构建（产出 bin/plugins-wasm/pathguard.wasm，也可用 make build-wasm）：
//
//	GOOS=wasip1 GOARCH=wasm go build -buildmode=c-shared \
//	  -o bin/plugins-wasm/pathguard.wasm ./plugins/wasm/examples/pathguard
//
// -buildmode=c-shared 产出 reactor 模式的 wasip1 模块：导出 _initialize
// 供宿主完成 Go runtime 初始化，随后 //go:wasmexport 导出的函数可被
// 宿主（plugins/wasm.go）反复调用。
package main

import (
	"strings"
	"unsafe"
)

// 宿主通过 get_buf 获取该缓冲区的地址并写入请求路径（最长 1024 字节）
var buf [1024]byte

//go:wasmexport get_buf
func getBuf() int32 {
	return int32(uintptr(unsafe.Pointer(&buf[0])))
}

//go:wasmexport on_request
func onRequest(pathLen int32) int32 {
	path := string(buf[:pathLen])
	// 示例规则：精确拦截 /blocked，前缀拦截 /internal/，均返回 403
	if path == "/blocked" || strings.HasPrefix(path, "/internal/") {
		return 403
	}
	return 0
}

func main() {}
