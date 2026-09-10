package main

import (
	"context"
	"log"

	"github.com/gin-gonic/gin"
	"github.com/hashicorp/go-version"
	"github.com/penwyp/mini-gateway/plugins"
)

const (
	pluginName        = "Ping"
	pluginDescription = "Ping plugin"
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

type PingPlugin struct {
}

func (i PingPlugin) PluginInfo() plugins.Info {
	return PluginInfo()
}

func (i PingPlugin) Execute(ctx context.Context) error {
	log.Println("PingPlugin")
	return nil
}

func (i PingPlugin) Setup(r gin.IRouter) {
	log.Println("PingPlugin Setup")
}

func NewPlugin() plugins.PluginInterface {
	return &PingPlugin{}
}

// 该包以 -buildmode=plugin 方式构建，main 不会被调用，仅为让 go build ./... 通过
func main() {}
