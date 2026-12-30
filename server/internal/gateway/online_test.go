package gateway

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
)

// 断线立即释放在线归属，过期后即使还未清理本地条目也不允许恢复。
func TestDetachedEpoch(t *testing.T) {
	ctx := context.Background()
	o := new(online)
	b := &binding{id: 42}
	if err := o.login(ctx, b, 1, 2, nil); err != nil {
		t.Fatal(err)
	}
	if err := o.disconnect(ctx, b); err != nil {
		t.Fatal(err)
	}
	if token, err := o.lookup(ctx, b.id); token != "" || err != nil {
		t.Fatal("离线会话仍占用归属", err)
	}
	o.local.Store(b.id, &detached{epoch: b.epoch, until: time.Now().Add(-time.Second)})
	if err := o.login(ctx, &binding{id: b.id}, 3, 4, &b.epoch); !errors.Is(err, errSessionExpired) {
		t.Fatal("已过期代次被接受", err)
	}
}

func TestRedisEpochExpiry(t *testing.T) {
	cache := miniredis.RunT(t)
	db := redis.NewClient(&redis.Options{Addr: cache.Addr()})
	defer db.Close()
	o := &online{db: db, prefix: "test:"}
	b := &binding{id: 42, token: "active", epoch: "original"}
	ctx := context.Background()
	keys := o.keys(b)
	if err := claim.Run(ctx, db, keys, b.token, "kick", b.epoch, "login").Err(); err != nil {
		t.Fatal(err)
	}
	if err := o.disconnect(ctx, b); err != nil {
		t.Fatal(err)
	}
	if cache.Exists(keys[0]) || cache.TTL(keys[1]) != 3*time.Minute {
		t.Fatal("断线保留期错误")
	}
	cache.FastForward(3 * time.Minute)
	got, err := claim.Run(ctx, db, keys, "next", "kick", b.epoch, "resume").Int()
	if err != nil || got != -1 || cache.Exists(keys[0]) || cache.Exists(keys[1]) {
		t.Fatal("过期重连恢复了归属", got, err)
	}
}

// 查询失败不能走离线分支，主动登出失败也不能让仍在线的玩家失去消息入口。
func TestUnknownOwnership(t *testing.T) {
	cache := miniredis.RunT(t)
	db := redis.NewClient(&redis.Options{Addr: cache.Addr(), MaxRetries: -1})
	defer db.Close()
	o := &online{db: db, prefix: "test:"}
	b := &binding{id: 42, token: "active"}
	o.tokens.Store(b.token, b)
	ctx := context.Background()
	if err := cache.Set("test:42", b.token); err != nil {
		t.Fatal(err)
	}
	cache.SetError("ERR temporary")
	if _, err := o.lookup(ctx, b.id); err == nil {
		t.Fatal("查询错误被当作离线")
	}
	if err := o.logout(ctx, b); err == nil {
		t.Fatal("错误确认登出")
	}
	if _, ok := o.tokens.Load(b.token); !ok {
		t.Fatal("登出失败后丢失索引")
	}
	cache.SetError("")
	if ok, err := o.current(ctx, b); err != nil || !ok {
		t.Fatal(ok, err)
	}
	if err := o.logout(ctx, b); err != nil {
		t.Fatal(err)
	}
	if _, ok := o.tokens.Load(b.token); ok || cache.Exists("test:42") {
		t.Fatal("登出成功后未清理归属")
	}
}
