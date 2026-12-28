package actor_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/mimis-s/mote/framework/actor"
	"github.com/mimis-s/mote/framework/app"
	"github.com/mimis-s/mote/framework/uid"
)

func startUID(t testing.TB) {
	t.Helper()
	g, err := (uid.Standalone{}).Constructor(app.Standalone)
	if err != nil {
		t.Fatal(err)
	}
	if err = g.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := g.Stop(context.Background()); err != nil {
			t.Error(err)
		}
	})
}

func assertExpired(t *testing.T, c actor.Context) {
	t.Helper()
	if c.Self() != (actor.Ref{}) || c.Caller() != (actor.Ref{}) || c.Origin() != (actor.Ref{}) || c.RequestID() != 0 {
		t.Fatal("旧上下文读取了新身份")
	}
	if _, err := c.CallID(); err != actor.ErrInactive {
		t.Fatal(err)
	}
	if _, err := inventory.consume(c, 1); err != actor.ErrInactive {
		t.Fatal(err)
	}
}

func TestCallIdentity(t *testing.T) {
	req := playerRequest()
	req.Caller = actor.Ref{Kind: "mote.cluster.v1.LoginActor", ID: 123}
	req.CallID = 12345
	check := func(c actor.Context, self, caller actor.Ref) {
		t.Helper()
		if c.Self() != self || c.Caller() != caller || c.Origin() != gateway || c.RequestID() != req.RequestID {
			t.Fatalf("预期 %v 调用 %v，实际 %v 调用 %v，入口 %v，请求 %d", caller, self, c.Caller(), c.Self(), c.Origin(), c.RequestID())
		}
	}
	var expired actor.Context
	inspectBag := func(_ *bag, c actor.Context, n int) (int, error) {
		check(c, inventory.Ref(), heroRef)
		expired = c
		return n, nil
	}
	err := actor.Run(context.Background(), req, func(root actor.Context) error {
		check(root, playerRef, req.Caller)
		if id, err := root.CallID(); err != nil || id != req.CallID {
			t.Fatal("上游调用编号未保留", id, err)
		}
		_, err := actor.Call(root, heroRef, func(h *hero, c actor.Context, n int) (int, error) {
			check(c, heroRef, playerRef)
			if _, err := inventory.consume(root, 1); err != actor.ErrInactive {
				t.Fatal("挂起的父帧仍能发起调用", err)
			}
			return actor.Call(c, h.bag.Ref(), inspectBag, n)
		}, 1)
		check(root, playerRef, req.Caller)
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	assertExpired(t, expired)
}

func TestLazyCallID(t *testing.T) {
	err := actor.Run(context.Background(), playerRequest(), func(root actor.Context) error {
		if root.Caller() != gateway {
			t.Fatal("省略调用者时应沿用入口身份")
		}
		_, err := actor.Call(root, inventory.Ref(), func(_ *bag, c actor.Context, n int) (int, error) {
			// 未启动 UID 时，只有实际读取本层 CallID 才需要发号。
			copyOfContext := c
			if _, err := c.CallID(); !errors.Is(err, uid.ErrNotReady) {
				t.Fatal(err)
			}
			startUID(t)
			id, err := c.CallID()
			if err != nil || id <= 0 {
				t.Fatal(id, err)
			}
			if again, err := copyOfContext.CallID(); err != nil || again != id {
				t.Fatal("值副本未共享编号", again, err)
			}
			return n, nil
		}, 1)
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
}

func TestGeneratedIDs(t *testing.T) {
	startUID(t)
	req := playerRequest()
	req.RequestID = 0
	err := actor.Run(context.Background(), req, func(root actor.Context) error {
		seen := map[int64]bool{root.RequestID(): true}
		if root.RequestID() <= 0 {
			t.Fatal("缺少自动分配的请求编号")
		}
		for range 2 {
			id, err := actor.Call(root, inventory.Ref(), func(_ *bag, c actor.Context, _ int) (int64, error) { return c.CallID() }, 0)
			if err != nil || seen[id] || id <= 0 {
				t.Fatal("调用编号重复", id, err)
			}
			seen[id] = true
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

func TestStandardContextAndCancellation(t *testing.T) {
	type key struct{}
	deadline := time.Now().Add(time.Minute)
	parent, cancel := context.WithDeadline(context.WithValue(context.Background(), key{}, 23), deadline)
	defer cancel()
	req := playerRequest()
	var saved actor.Context
	err := actor.Run(parent, req, func(c actor.Context) error {
		saved = c
		if d, ok := c.Deadline(); !ok || d != deadline || c.Value(key{}) != 23 || c.Done() != parent.Done() {
			t.Fatal("请求上下文未透传")
		}
		cancel()
		_, err := inventory.consume(c, 1)
		return err
	})
	if err != context.Canceled || saved.Err() != context.Canceled || saved.Value(key{}) != 23 {
		t.Fatal(err)
	}
	assertExpired(t, saved)
	handle := func(actor.Context) error { t.Fatal("无效请求进入了业务方法"); return nil }
	if err = actor.Run(parent, req, handle); err != context.Canceled {
		t.Fatal(err)
	}
}

func TestInvalidRequest(t *testing.T) {
	req := playerRequest()
	handle := func(actor.Context) error { t.Fatal("无效请求进入了业务方法"); return nil }
	if err := actor.Run(context.Background(), actor.Request{}, handle); err != actor.ErrInvalidRequest {
		t.Fatal(err)
	}
	if err := actor.Run(nil, req, handle); err != actor.ErrInvalidRequest {
		t.Fatal(err)
	}
	req.Caller = actor.Ref{ID: 1}
	if err := actor.Run(context.Background(), req, handle); err != actor.ErrInvalidRequest {
		t.Fatal(err)
	}
	req.Caller = actor.Ref{}
	req.RequestID = 0
	if err := actor.Run(context.Background(), req, handle); err != uid.ErrNotReady {
		t.Fatal(err)
	}
}
