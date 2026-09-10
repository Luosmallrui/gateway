# 多阶段构建：编译阶段使用完整 Go 工具链，运行阶段使用精简 alpine
# 构建：docker build -t mini-gateway:latest .
# 运行：docker run -p 8380:8380 -p 9300:9300 mini-gateway:latest

# ---------- 编译阶段 ----------
FROM golang:1.24-alpine AS builder

WORKDIR /app

# 优先拷贝依赖清单，利用 Docker 层缓存加速重复构建
COPY go.mod go.sum ./
RUN go mod download

COPY . .

# 编译主程序（静态链接，无 CGO 依赖）
# 同时交叉编译 WASM 示例插件（wasip1，可在 Linux 容器内正常构建）
ARG VERSION=0.1.0
RUN CGO_ENABLED=0 GOOS=linux go build \
      -ldflags "-X main.Version=${VERSION}" \
      -o /mini-gateway ./cmd/gateway \
    && mkdir -p /wasm-plugins \
    && for dir in plugins/wasm/examples/*; do \
         if [ -f "$dir/main.go" ]; then \
           name=$(basename "$dir"); \
           (cd "$dir" && GOOS=wasip1 GOARCH=wasm go build -buildmode=c-shared \
             -o "/wasm-plugins/${name}.wasm" .); \
         fi; \
       done

# ---------- 运行阶段 ----------
FROM alpine:3.20

# ca-certificates：出站 HTTPS 所需；tzdata：时区支持
# 预先创建 logs 目录并授权给运行用户（lumberjack 日志切割需要写权限）
RUN apk add --no-cache ca-certificates tzdata \
    && adduser -D -u 10001 gateway \
    && mkdir -p /app/logs && chown -R gateway:gateway /app

WORKDIR /app

COPY --from=builder /mini-gateway /app/mini-gateway
COPY --from=builder /wasm-plugins/ /app/bin/plugins-wasm/
COPY config/ /app/config/
COPY templates/ /app/templates/

# 注意：容器内 127.0.0.1 指向容器自身，cache.addr / 后端 target 等
# 需按部署环境改为可达地址（或挂载自定义 config.yaml 覆盖）：
#   docker run -v $(pwd)/config/config.yaml:/app/config/config.yaml ...
USER gateway

# 8380 数据面，9300 管理面（Admin API）
EXPOSE 8380 9300

ENTRYPOINT ["/app/mini-gateway"]
