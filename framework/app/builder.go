package app

import (
	"fmt"

	"github.com/mimis-s/mote/framework/di"
)

// Mode 是节点的运行模式，供启动装配层选择对应的基础设施。
type Mode string

const (
	// Standalone 在单个进程中运行。
	Standalone Mode = "standalone"
	// Cluster 在集群中运行当前节点。
	Cluster Mode = "cluster"
)

// Builder 收集节点依赖和服务声明。每次 Build 都创建独立的节点和服务容器。
// 请在同一个协程内配置和构建。
type Builder struct {
	mode      Mode          // 构建时注入节点的运行模式，默认单点。
	providers []di.Provider // 待登记到节点根容器的依赖声明。
	services  []Service     // 按追加顺序保存的全部可用服务。
	selected  []string      // 当前节点启用的服务名，nil 表示未指定清单。
}

// NewBuilder 创建默认使用单点模式的应用构建器。
func NewBuilder() *Builder {
	return &Builder{mode: Standalone}
}

// WithMode 设置运行模式，Build 时校验并将其登记为节点依赖。
func (b *Builder) WithMode(mode Mode) *Builder {
	b.mode = mode
	return b
}

// Add 追加节点依赖，允许分批登记，构造顺序由 DI 决定。
func (b *Builder) Add(providers ...di.Provider) *Builder {
	b.providers = append(b.providers, providers...)
	return b
}

// Build 校验声明并构造节点，组件的 Init 和 Start 留给应用启动时执行。
// 构建成功后若决定不启动，调用 Application.Stop 释放已构造的资源。
func (b *Builder) Build() (*Application, error) {
	if b.mode != Standalone && b.mode != Cluster {
		return nil, fmt.Errorf("app: unknown mode %q", b.mode)
	}
	node := di.NewNode()
	a := New(node)
	if err := node.Add(di.Supply(b.mode), di.Supply[Readiness](a), di.Supply(ReadySignal(a.ready))); err != nil {
		return nil, err
	}
	if err := node.Add(b.providers...); err != nil {
		return nil, err
	}
	if err := b.registerServices(a); err != nil {
		return nil, err
	}
	if err := node.Build(); err != nil {
		return nil, fmt.Errorf("app: build: %w", err)
	}
	a.phase = built
	return a, nil
}
