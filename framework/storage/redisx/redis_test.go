package redisx_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/alicebob/miniredis/v2/server"
	"github.com/mimis-s/mote/framework/app"
	"github.com/mimis-s/mote/framework/config"
	"github.com/mimis-s/mote/framework/di"
	"github.com/mimis-s/mote/framework/storage/redisx"
	"github.com/redis/go-redis/v9"
)

type sessionRedis interface{ redis.UniversalClient }
type cacheRedis interface{ redis.UniversalClient }

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func load(t *testing.T, yaml string) (*config.Config, string) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "node.yaml")
	must(t, os.WriteFile(path, []byte(yaml), 0600))
	cfg, err := config.Load(path)
	must(t, err)
	return cfg, path
}

func waitClosed(t *testing.T, servers ...*miniredis.Miniredis) {
	t.Helper()
	for _, s := range servers {
		deadline := time.Now().Add(2 * time.Second)
		for s.CurrentConnectionCount() != 0 {
			if time.Now().After(deadline) {
				t.Fatalf("%s 仍有 %d 个连接", s.Addr(), s.CurrentConnectionCount())
			}
			time.Sleep(time.Millisecond)
		}
	}
}

func TestStandaloneLifecycle(t *testing.T) {
	s := miniredis.RunT(t)
	s.RequireAuth("test-password")
	cfg, path := load(t, fmt.Sprintf(`redis:
  default:
    addrs: [%q]
    password: test-password
    db: 2
    pool_size: 8
    max_active_conns: 12
    pool_timeout: 150ms
    dial_timeout: 1s
    read_timeout: 2s
    write_timeout: 3s
  unused:
    disabled: true
`, s.Addr()))
	node := di.NewNode()
	player, gateway := node.Service("player"), node.Service("gateway")
	must(t, node.Add(di.Supply(cfg), di.SingleProvide(redisx.New("redis.default"))))
	must(t, node.Build())
	t.Cleanup(func() { must(t, node.Close()) })
	client, err := di.Resolve[redis.UniversalClient](player)
	must(t, err)
	peer, err := di.Resolve[redis.UniversalClient](gateway)
	must(t, err)
	if client != peer || s.CurrentConnectionCount() == 0 {
		t.Fatal("节点构建阶段应完成 PING 并向两个服务注入同一实例")
	}
	opt := client.(*redis.Client).Options()
	if opt.PoolSize != 8 || opt.MaxActiveConns != 12 || opt.PoolTimeout != 150*time.Millisecond ||
		opt.DialTimeout != time.Second || opt.ReadTimeout != 2*time.Second || opt.WriteTimeout != 3*time.Second {
		t.Fatal("连接池参数与配置不一致")
	}
	ctx := context.Background()
	must(t, client.Set(ctx, "player", "alice", 0).Err())
	if v, err := s.DB(2).Get("player"); err != nil || v != "alice" {
		t.Fatal(v, err)
	}
	must(t, os.WriteFile(path, []byte("redis: {default: {mode: invalid}}"), 0600))
	must(t, cfg.Reload())
	must(t, player.Close())
	must(t, peer.Ping(ctx).Err())
	if peer.PoolStats().Hits == 0 {
		t.Fatal("未复用已有连接")
	}
	must(t, node.Close())
	waitClosed(t, s)
	if err := client.Ping(ctx).Err(); !errors.Is(err, redis.ErrClosed) {
		t.Fatal(err)
	}
}

type dependencies struct {
	Session sessionRedis // 会话池。
	Cache   cacheRedis   // 缓存池。
}

type consumer struct {
	deps dependencies // 经构造方法一次性注入的两个客户端。
}

func (c *consumer) Constructor(deps dependencies) { c.deps = deps }

func TestNamedClients(t *testing.T) {
	session, cache := miniredis.RunT(t), miniredis.RunT(t)
	cfg, _ := load(t, fmt.Sprintf("redis:\n  session: {addrs: [%q]}\n  cache: {mode: cluster, addrs: [%q]}\n", session.Addr(), cache.Addr()))
	node := di.NewNode()
	scope := node.Service("player")
	must(t, node.Add(di.Supply(cfg),
		di.SingleProvide(redisx.NewAs[sessionRedis]("redis.session")),
		di.SingleProvide(redisx.NewAs[cacheRedis]("redis.cache"))))
	must(t, scope.Add(di.Scoped[*consumer]()))
	must(t, node.Build())
	t.Cleanup(func() { must(t, node.Close()) })
	c, err := di.Resolve[*consumer](scope)
	must(t, err)
	if _, ok := c.deps.Cache.(*redis.ClusterClient); !ok {
		t.Fatal("只有一个种子地址时也应创建集群客户端")
	}
	ctx := context.Background()
	must(t, c.deps.Session.Set(ctx, "key", "session", 0).Err())
	must(t, c.deps.Cache.Set(ctx, "key", "cache", 0).Err())
	for want, srv := range map[string]*miniredis.Miniredis{"session": session, "cache": cache} {
		if got, err := srv.Get("key"); err != nil || got != want {
			t.Fatal(want, got, err)
		}
	}
	must(t, node.Close())
	waitClosed(t, session, cache)
}

func TestSentinelDiscovery(t *testing.T) {
	// 模拟哨兵返回主节点地址，实际数据读写始终落到独立的数据节点。
	sentinel, master := miniredis.RunT(t), miniredis.RunT(t)
	sentinel.RequireAuth("sentinel-pass")
	master.RequireAuth("master-pass")
	must(t, sentinel.Server().Register("SENTINEL", func(c *server.Peer, _ string, args []string) {
		if len(args) != 2 || args[1] != "main" {
			c.WriteError("ERR unknown master")
			return
		}
		switch strings.ToLower(args[0]) {
		case "get-master-addr-by-name":
			c.WriteLen(2)
			c.WriteBulk(master.Host())
			c.WriteBulk(master.Port())
		case "sentinels":
			c.WriteLen(0)
		default:
			c.WriteError("ERR unknown command")
		}
	}))
	cfg, _ := load(t, fmt.Sprintf(`redis:
  mode: sentinel
  addrs: [%q]
  master_name: main
  sentinel_password: sentinel-pass
  password: master-pass
`, sentinel.Addr()))
	client, err := redisx.New("redis").Constructor(cfg)
	must(t, err)
	t.Cleanup(func() { must(t, client.Close()) })
	must(t, client.Set(context.Background(), "key", "master", 0).Err())
	if v, err := master.Get("key"); err != nil || v != "master" {
		t.Fatal(v, err)
	}
}

func TestBuildRollback(t *testing.T) {
	good, bad := miniredis.RunT(t), miniredis.RunT(t)
	bad.RequireAuth("expected")
	cfg, _ := load(t, fmt.Sprintf("redis:\n  session: {addrs: [%q]}\n  cache: {addrs: [%q], password: wrong-secret}\n", good.Addr(), bad.Addr()))
	_, err := app.NewBuilder().Add(di.Supply(cfg),
		di.SingleProvide(redisx.NewAs[sessionRedis]("redis.session")),
		di.SingleProvide(redisx.NewAs[cacheRedis]("redis.cache"))).Build()
	if err == nil || !strings.Contains(err.Error(), "redis.cache: ping") || strings.Contains(err.Error(), "wrong-secret") {
		t.Fatal(err)
	}
	if good.TotalConnectionCount() == 0 || bad.TotalConnectionCount() == 0 {
		t.Fatal("未实际创建两个连接池")
	}
	waitClosed(t, good, bad)
}

func TestAppStop(t *testing.T) {
	s := miniredis.RunT(t)
	cfg, _ := load(t, fmt.Sprintf("redis: {addrs: [%q]}", s.Addr()))
	a, err := app.NewBuilder().Add(di.Supply(cfg), di.SingleProvide(redisx.New("redis"))).Build()
	must(t, err)
	ctx := context.Background()
	must(t, a.Start(ctx))
	must(t, a.Stop(ctx))
	waitClosed(t, s)
}

func TestStartupPingTimeout(t *testing.T) {
	s := miniredis.RunT(t)
	// 允许正常完成握手，但不返回 PING 结果，验证启动超时独立于常规读取超时。
	s.Server().SetPreHook(func(_ *server.Peer, cmd string, _ ...string) bool {
		return strings.EqualFold(cmd, "ping")
	})
	cfg, _ := load(t, fmt.Sprintf("redis: {addrs: [%q], ping_timeout: 100ms, read_timeout: 5s}", s.Addr()))
	start := time.Now()
	client, err := redisx.New("redis").Constructor(cfg)
	if err == nil || client != nil || !strings.Contains(err.Error(), "redis: ping") || time.Since(start) > 2*time.Second {
		t.Fatalf("启动超时未生效，耗时 %v，错误 %v", time.Since(start), err)
	}
	waitClosed(t, s)
}

func TestClientTypeMismatch(t *testing.T) {
	cfg, _ := load(t, "redis: {addrs: ['127.0.0.1:6379']}")
	if _, err := redisx.NewAs[*redis.ClusterClient]("redis").Constructor(cfg); err == nil || !strings.Contains(err.Error(), "client type") {
		t.Fatal(err)
	}
}

func TestMissingSectionAndDuplicateRegistration(t *testing.T) {
	s := miniredis.RunT(t)
	cfg, _ := load(t, fmt.Sprintf("redis: {default: {addrs: [%q]}}", s.Addr()))
	_, err := app.NewBuilder().Add(di.Supply(cfg), di.SingleProvide(redisx.New("redis.missing"))).Build()
	if err == nil || !strings.Contains(err.Error(), "redis.missing") {
		t.Fatal(err)
	}
	// 两个路径的返回类型相同，必须在第一个连接池创建前拒绝重复注册。
	_, err = app.NewBuilder().Add(di.Supply(cfg),
		di.SingleProvide(redisx.New("redis.default")),
		di.SingleProvide(redisx.New("redis.other"))).Build()
	if err == nil || !strings.Contains(err.Error(), "duplicate provider") || s.TotalConnectionCount() != 0 {
		t.Fatal(err)
	}
}

func TestInvalidConfig(t *testing.T) {
	for _, fields := range []string{
		"", "mode: other", "db: -1", "mode: sentinel", "mode: cluster, db: 2",
		"master_name: group", "sentinel_username: name", "sentinel_password: secret",
		"pool_size: -1", "pool_size: 2, min_idle_conns: 3", "min_idle_conns: 4, max_active_conns: 3",
		"ping_timeout: -1s", "read_timeout: -5ms", "typo: true",
		"addrs: ['localhost']", "addrs: ['a:0']", "addrs: ['localhost:1', 'localhost:2']",
	} {
		if fields != "" && !strings.HasPrefix(fields, "addrs:") {
			fields = "addrs: ['localhost:6379'], " + fields
		}
		cfg, _ := load(t, "redis: {"+fields+"}")
		if _, err := config.Read[redisx.Config](cfg, "redis"); err == nil {
			t.Errorf("不应通过校验 %q", fields)
		}
	}
}
