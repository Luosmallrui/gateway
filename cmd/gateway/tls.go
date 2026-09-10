package main

import (
	"crypto/tls"
	"sync/atomic"
	"time"

	"github.com/fsnotify/fsnotify"
	"github.com/penwyp/mini-gateway/config"
	"github.com/penwyp/mini-gateway/pkg/logger"
	"go.uber.org/zap"
)

// certReloader 持有当前生效的 TLS 证书，并监听证书/私钥文件变化实现热加载。
//
// 大厂网关的证书管理要求"换证书不断连接、不重启进程"（Kong/Envoy 均支持
// 证书热更新）。这里通过 tls.Config.GetCertificate 回调 + atomic.Value
// 实现：握手时取当前证书，fsnotify 检测到文件变更后原子替换，
// 已建立的连接不受影响，新握手自动使用新证书。
type certReloader struct {
	cert     atomic.Value // 存储 tls.Certificate
	certFile string
	keyFile  string
}

// newCertReloader 加载初始证书并启动文件监听
func newCertReloader(cfg config.TLS) (*certReloader, error) {
	r := &certReloader{certFile: cfg.CertFile, keyFile: cfg.KeyFile}
	if err := r.reload(); err != nil {
		return nil, err
	}

	watcher, err := fsnotify.NewWatcher()
	if err != nil {
		// 监听失败不致命：证书已加载，只是失去热更新能力
		logger.Warn("TLS 证书文件监听初始化失败，证书热更新不可用", zap.Error(err))
		return r, nil
	}
	if err := watcher.Add(cfg.CertFile); err != nil {
		logger.Warn("TLS 证书文件监听失败", zap.String("file", cfg.CertFile), zap.Error(err))
	}
	if err := watcher.Add(cfg.KeyFile); err != nil {
		logger.Warn("TLS 私钥文件监听失败", zap.String("file", cfg.KeyFile), zap.Error(err))
	}

	go r.watchLoop(watcher)
	return r, nil
}

// reload 从磁盘重新加载证书并原子替换
func (r *certReloader) reload() error {
	cert, err := tls.LoadX509KeyPair(r.certFile, r.keyFile)
	if err != nil {
		return err
	}
	r.cert.Store(cert)
	logger.Info("TLS 证书已加载", zap.String("certFile", r.certFile))
	return nil
}

// watchLoop 监听证书文件变更。写入证书文件通常伴随多次事件（write/rename），
// 且 cert 与 key 往往分开写入，因此收到事件后稍作防抖再重载，
// 避免加载到"新证书 + 旧私钥"的中间态。
func (r *certReloader) watchLoop(watcher *fsnotify.Watcher) {
	defer watcher.Close()
	const debounce = 300 * time.Millisecond
	var timer *time.Timer
	var timerC <-chan time.Time

	for {
		select {
		case event, ok := <-watcher.Events:
			if !ok {
				return
			}
			if event.Op&(fsnotify.Write|fsnotify.Create|fsnotify.Rename) == 0 {
				continue
			}
			// 防抖：重置计时器，合并连续的变更事件
			if timer != nil {
				timer.Stop()
			}
			timer = time.NewTimer(debounce)
			timerC = timer.C
		case <-timerC:
			if err := r.reload(); err != nil {
				logger.Error("TLS 证书热更新失败，继续使用旧证书", zap.Error(err))
			} else {
				logger.Info("TLS 证书已热更新")
			}
			timerC = nil
		case err, ok := <-watcher.Errors:
			if !ok {
				return
			}
			logger.Warn("TLS 证书文件监听错误", zap.Error(err))
		}
	}
}

// GetCertificate 实现 tls.Config.GetCertificate 回调
func (r *certReloader) GetCertificate(*tls.ClientHelloInfo) (*tls.Certificate, error) {
	cert := r.cert.Load().(tls.Certificate)
	return &cert, nil
}

// buildTLSConfig 根据配置构造数据面 TLS 配置；未启用时返回 nil
func buildTLSConfig(cfg *config.Config) (*tls.Config, error) {
	if !cfg.Server.TLS.Enabled {
		return nil, nil
	}
	reloader, err := newCertReloader(cfg.Server.TLS)
	if err != nil {
		return nil, err
	}
	return &tls.Config{
		GetCertificate: reloader.GetCertificate,
		MinVersion:     tls.VersionTLS12, // 主流基线：TLS1.2+
	}, nil
}
