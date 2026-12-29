// Package pprof 为显式启用诊断的节点挂载 Go 性能分析端点。
// 标准库 net/http/pprof 也会注册到 DefaultServeMux，业务 HTTP 服务应使用独立路由。
package pprof

import (
	"net/http"
	httppprof "net/http/pprof"

	"github.com/mimis-s/mote/framework/app"
	"github.com/mimis-s/mote/framework/di"
	"github.com/mimis-s/mote/plugins/management"
)

// Register 依赖 Management 插件，不额外监听端口。仅在可信网络启用。
func Register(b *app.Builder) {
	b.Add(di.Single[*routes]())
}

type routes struct{}

// Constructor 在管理端口启动前挂载诊断路由，命名的运行时快照由 Index 分发。
func (*routes) Constructor(s *management.Server) {
	s.Handle("GET /debug/pprof/", http.HandlerFunc(httppprof.Index))
	s.Handle("GET /debug/pprof/cmdline", http.HandlerFunc(httppprof.Cmdline))
	s.Handle("GET /debug/pprof/profile", http.HandlerFunc(httppprof.Profile))
	s.Handle("GET /debug/pprof/symbol", http.HandlerFunc(httppprof.Symbol))
	s.Handle("GET /debug/pprof/trace", http.HandlerFunc(httppprof.Trace))
}
