package actor_test

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/mimis-s/mote/framework/actor"
	"github.com/mimis-s/mote/framework/config"
	"github.com/mimis-s/mote/framework/di"
)

func TestLimiterIsolationAndReserve(t *testing.T) {
	ctx := context.Background()
	l := limiter(t, 1, 5)
	p := group(t, l, actor.GroupConfig{Key: playerRef, Role: actor.Player})
	g := group(t, l, actor.GroupConfig{Key: guildRef, Role: actor.Public})
	r := group(t, l, actor.GroupConfig{Key: rankRef, Role: actor.Public})
	other := group(t, limiter(t, 1, 5), actor.GroupConfig{Key: gateway, Role: actor.Gateway})
	release, first := hold(t, func(fn func(actor.Context) error) error { return p.Run(ctx, request(playerRef), fn) })
	if p.Run(ctx, request(playerRef), noop) != actor.ErrBusy || p.Control(ctx, request(playerRef), noop) != actor.ErrBusy || g.Run(ctx, request(guildRef), noop) != actor.ErrBusy {
		t.Fatal("普通请求绕过了执行权或额度限制")
	}
	control, second := hold(t, func(fn func(actor.Context) error) error { return g.Control(ctx, request(guildRef), fn) })
	if g.Run(ctx, request(guildRef), noop) != actor.ErrBusy || r.Control(ctx, request(rankRef), noop) != actor.ErrBusy || other.Run(ctx, request(gateway), noop) != nil {
		t.Fatal("控制额度或服务之间未隔离")
	}
	if s := l.Stats(); s.Active != 1 || s.Reserved != 1 || s.Rejected != 2 {
		t.Fatal(s)
	}
	if err := l.SetLimits(actor.Limits{Concurrency: 2, Control: 1, Pending: 5}); err != nil {
		t.Fatal(err)
	}
	if err := r.Run(ctx, request(rankRef), noop); err != nil {
		t.Fatal(err)
	}
	release()
	control()
	result(t, first, nil)
	result(t, second, nil)
	if s := l.Stats(); s.Active != 0 || s.Reserved != 0 || s.Pending != 0 {
		t.Fatal(s)
	}
	if _, err := actor.NewLimiter(actor.Limits{}); err == nil {
		t.Fatal("错误额度被接受")
	}
	if err := l.Close(); err != nil || l.Stats().Limits != (actor.Limits{}) {
		t.Fatal(err)
	}
}

func TestServiceLimiterReload(t *testing.T) {
	path := filepath.Join(t.TempDir(), "mote.yaml")
	write := func(data string) {
		t.Helper()
		if err := os.WriteFile(path, []byte(data), 0600); err != nil {
			t.Fatal(err)
		}
	}
	write("player_limits: {concurrency: 2}\n")
	file, err := config.Load(path)
	if err != nil {
		t.Fatal(err)
	}
	if err = file.SetReloadInterval(0); err != nil {
		t.Fatal(err)
	}
	node := di.NewNode()
	defer node.Close()
	player, guild := node.Service("player"), node.Service("guild")
	if err = node.Add(di.Supply(file)); err != nil {
		t.Fatal(err)
	}
	if err = player.Add(di.ScopeProvide(actor.LimitSection("player_limits"))); err != nil {
		t.Fatal(err)
	}
	if err = guild.Add(di.ScopeProvide(actor.LimitSection("guild_limits"))); err != nil {
		t.Fatal(err)
	}
	if err = node.Build(); err != nil {
		t.Fatal(err)
	}
	l, err := di.Resolve[*actor.Limiter](player)
	if err != nil {
		t.Fatal(err)
	}
	other, err := di.Resolve[*actor.Limiter](guild)
	if err != nil || other == l || other.Stats().Limits != actor.DefaultLimits() || l.SetLimits(actor.DefaultLimits()) == nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	start := func(id int64) (func(), <-chan error) {
		key := actor.Ref{Kind: playerRef.Kind, ID: id}
		g := group(t, l, actor.GroupConfig{Key: key, Role: actor.Player})
		return hold(t, func(fn func(actor.Context) error) error { return g.Run(ctx, request(key), fn) })
	}
	stop1, d1 := start(1)
	stop2, d2 := start(2)
	write("player_limits: {concurrency: 1}\n")
	if err = file.Reload(); err != nil || l.Stats().Active != 2 || l.Stats().Limits.Concurrency != 1 {
		t.Fatal(err, l.Stats())
	}
	stop1()
	result(t, d1, nil)
	g := group(t, l, actor.GroupConfig{Key: playerRef, Role: actor.Player})
	if g.Run(ctx, request(playerRef), noop) != actor.ErrBusy {
		t.Fatal("缩容后仍然分发新额度")
	}
	write("player_limits: {concurrency: 0}\n")
	if file.Reload() == nil || l.Stats().Limits.Concurrency != 1 {
		t.Fatal("无效配置覆盖了可用值")
	}
	write("broken: {concurrency: -1}\n")
	if err := file.Reload(); err != nil {
		t.Fatal(err)
	}
	if _, err := actor.LimitSection("broken").Constructor(di.Optional[*config.Config]{Value: file}); err == nil {
		t.Fatal("未拒绝无效的初始并发设置")
	}
	write("player_limits: {concurrency: 3}\n")
	if err = file.Reload(); err != nil || g.Run(ctx, request(playerRef), noop) != nil {
		t.Fatal(err)
	}
	stop2()
	result(t, d2, nil)
	if err = player.Close(); err != nil || l.Stats().Limits != (actor.Limits{}) || other.Stats().Limits != actor.DefaultLimits() {
		t.Fatal(err, l.Stats(), other.Stats())
	}
}
