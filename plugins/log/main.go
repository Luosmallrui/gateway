package main

import (
	"context"
	"log"
	"time"

	"github.com/hashicorp/go-version"
	"github.com/penwyp/mini-gateway/plugins"

	"github.com/gin-gonic/gin"
	"github.com/penwyp/mini-gateway/pkg/logger"
	"go.uber.org/zap"
)

const (
	pluginName        = "Log"
	pluginDescription = "Log plugin"
	pluginVersion     = "1.0.0"
)

func PluginInfo() plugins.Info {
	plugVersion, _ := version.NewVersion(pluginVersion)
	return plugins.Info{
		Name:        pluginName,
		Description: pluginDescription,
		Signature:   plugins.SIGNATURE,
		Version:     plugVersion,
	}
}

type LogPlugin struct{}

func (p *LogPlugin) PluginInfo() plugins.Info {
	return PluginInfo()
}

func (p *LogPlugin) Setup(r gin.IRouter) {
	r.Use(func(c *gin.Context) {
		start := time.Now()
		c.Next()
		latency := time.Since(start)
		logger.Info("Request processed",
			zap.String("method", c.Request.Method),
			zap.String("path", c.Request.URL.Path),
			zap.Int("status", c.Writer.Status()),
			zap.Duration("latency", latency),
		)
	})
}

func (p *LogPlugin) Execute(ctx context.Context) error {
	log.Println("Log")
	return nil

}

func NewPlugin() plugins.PluginInterface {
	return &LogPlugin{}
}

// 该包以 -buildmode=plugin 方式构建，main 不会被调用，仅为让 go build ./... 通过
func main() {}
