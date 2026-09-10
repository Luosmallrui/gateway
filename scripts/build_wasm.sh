#!/bin/bash
# build_wasm.sh — 编译全部 WASM 示例插件到 bin/plugins-wasm/
#
# 用法：bash scripts/build_wasm.sh（或 make build-wasm）
#
# Windows Git Bash 注意事项：make 会净化子进程环境（丢失 USERPROFILE/
# HOMEDRIVE 等），而 Windows 版 go 依赖 USERPROFILE 定位 GOPATH 与模块缓存。
# 因此在 Windows（MSYS/MINGW）下先通过 cmd 取回真实的 USERPROFILE。
set -e

cd "$(dirname "$0")/.."

case "$(uname -s)" in
  MINGW*|MSYS*|CYGWIN*)
    # make 等工具会净化环境（丢失 USERPROFILE/HOMEDRIVE），此时 Windows 版
    # go 无法定位模块缓存。从 HOME（/c/Users/<user>）推导 USERPROFILE
    # （C:/Users/<user>，go 接受正斜杠形式），仅作兜底。
    if [ -z "$USERPROFILE" ] && [ -n "$HOME" ]; then
      export USERPROFILE="$(echo "$HOME" | sed 's|^/\([a-zA-Z]\)/\(.*\)|\U\1:/\2|')"
    fi
    # GOCACHE 默认位于 %LocalAppData%\go-build，同样需要兜底
    if [ -z "$LOCALAPPDATA" ] && [ -n "$USERPROFILE" ]; then
      export LOCALAPPDATA="$USERPROFILE/AppData/Local"
    fi
    ;;
esac

mkdir -p bin/plugins-wasm

for dir in plugins/wasm/examples/*; do
  if [ -f "$dir/main.go" ]; then
    name="$(basename "$dir")"
    echo "Building $dir -> bin/plugins-wasm/$name.wasm"
    (cd "$dir" && GOOS=wasip1 GOARCH=wasm go build -buildmode=c-shared \
      -o "../../../../bin/plugins-wasm/$name.wasm" .)
  fi
done

echo "WASM plugins built successfully"
