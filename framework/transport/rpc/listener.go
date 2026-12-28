package rpc

import (
	"log/slog"
	"net"
	"strconv"
	"sync"

	"github.com/mimis-s/mote/framework/config"
)

// Listen 显式启动 TCP 监听，传 nil 使用默认端口。交给 grpc.Server.Serve 后由服务端负责关闭。
// 切换端口只关闭旧的监听套接字，已接入的连接继续由同一台 gRPC 服务器处理。
func Listen(live *config.Live[Config]) (net.Listener, error) {
	if live == nil {
		return listenPort(DefaultConfig().Port)
	}
	l := &listener{}
	l.mu.Lock()
	l.unsubscribe = live.OnChange(func(_, _ *Config) {
		l.mu.Lock()
		defer l.mu.Unlock()
		next := live.Get()
		if l.current == nil || next == nil || next.Port == l.port {
			return
		}
		fresh, err := listenPort(next.Port)
		if err != nil {
			slog.Error("RPC 切换端口失败，保留原监听", "port", l.port, "requested", next.Port, "error", err)
			return
		}
		old := l.current
		l.current, l.port, l.addr = fresh, next.Port, fresh.Addr()
		_ = old.Close()
	})
	cfg := live.Get()
	if cfg == nil {
		l.mu.Unlock()
		l.unsubscribe()
		return nil, ErrClosed
	}
	l.port = cfg.Port
	ln, err := listenPort(l.port)
	l.current = ln
	if err == nil {
		l.addr = ln.Addr()
	}
	l.mu.Unlock()
	if err != nil {
		l.unsubscribe()
		return nil, err
	}
	return l, nil
}

func listenPort(port int) (net.Listener, error) {
	return net.Listen("tcp", ":"+strconv.Itoa(port))
}

type listener struct {
	mu          sync.Mutex   // 串行化端口切换和关闭。
	current     net.Listener // 当前接收连接的监听器，关闭后置空。
	port        int          // 已成功绑定的端口。
	addr        net.Addr     // 关闭后仍可查询最后使用的地址。
	unsubscribe func()       // 关闭时注销配置通知。
}

func (l *listener) Accept() (net.Conn, error) {
	for {
		l.mu.Lock()
		ln := l.current
		l.mu.Unlock()
		if ln == nil {
			return nil, net.ErrClosed
		}
		conn, err := ln.Accept()
		if err == nil {
			return conn, nil
		}
		l.mu.Lock()
		replaced := l.current != nil && l.current != ln
		l.mu.Unlock()
		if !replaced {
			return nil, err
		}
	}
}

func (l *listener) Addr() net.Addr {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.addr
}

func (l *listener) Close() error {
	l.unsubscribe()
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.current == nil {
		return net.ErrClosed
	}
	err := l.current.Close()
	l.current = nil
	return err
}
