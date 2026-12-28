package actor

import (
	"context"
	"testing"
)

// 直接复用同一个环境，避免依赖 sync.Pool 是否恰好返回了上次的对象。
func TestExecutionReuse(t *testing.T) {
	target := Ref{Kind: "test.Player", ID: 1}
	e := new(execution)
	old := e.push(context.Background(), target, 101)
	if !old.pop(busy) || e.depth != 0 || e.frames[0] != (frame{}) {
		t.Fatal("退出没有清理帧")
	}
	// 同一入口、同一逻辑 CallID 的重试也必须获得不同的执行资格。
	current := e.push(context.Background(), target, 101)
	if current.token == old.token || old.Self() != (Ref{}) {
		t.Fatal("旧令牌在新请求中复活")
	}
	done := make(chan bool, 1)
	go func() {
		for range 10000 {
			if _, err := old.CallID(); err != ErrInactive {
				done <- false
				return
			}
		}
		done <- true
	}()
	for range 10000 {
		if id, err := current.CallID(); id != 101 || err != nil {
			t.Fatal(id, err)
		}
	}
	if !<-done || !current.pop(busy) {
		t.Fatal("旧调用干扰了当前请求")
	}
}

func TestTokenNeverWraps(t *testing.T) {
	player := Ref{Kind: "test.Player", ID: 1}
	bag := Ref{Kind: "test.Bag", ID: 1}
	e := &execution{sequence: lastToken - 1, request: Request{Members: map[Ref]any{bag: 1}}}
	root := e.push(context.Background(), player, 0)
	_, err := Call(root, bag, func(int, Context, int) (int, error) { t.Fatal("令牌耗尽后仍进入业务"); return 0, nil }, 0)
	if err != ErrInactive || !root.pop(busy) || e.sequence != lastToken {
		t.Fatal(err)
	}
}

// 模拟父方法在子调用取得栈操作权后、发布新令牌前退出。
func TestRetiredExecutionCannotResume(t *testing.T) {
	e := new(execution)
	root := e.push(context.Background(), Ref{Kind: "test.Player", ID: 1}, 0)
	if !root.claim() || root.finish() {
		t.Fatal("执行权被占用时不能回收根请求")
	}
	child := e.push(context.Background(), Ref{Kind: "test.Bag", ID: 1}, 0)
	if child.exec != nil || root.release() || e.active.Load() != retired {
		t.Fatal("已隔离的环境被重新激活")
	}
}
