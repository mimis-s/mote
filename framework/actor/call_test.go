package actor_test

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"sync"
	"testing"

	"github.com/mimis-s/mote/framework/actor"
)

// 模拟将来的生成代码。引用只持有角色编号，调用走实际的成员查找和方法分派。
type bagKind struct{}

func (bagKind) ActorKind() string { return "mote.cluster.v1.BagActor" }

type bagRef struct {
	actor.TypedRef[bagKind] // 编译期确定的背包类型和运行时角色编号。
}

func (r bagRef) consume(c actor.Context, n int64) (int64, error) {
	return actor.Call(c, r.Ref(), (*bag).consume, n)
}

type bag struct {
	total int64 // 保存可观测结果，避免空操作被编译器消除。
}

//go:noinline
func (b *bag) consume(_ actor.Context, n int64) (int64, error) {
	b.total += n
	return b.total, nil
}

type hero struct {
	bag bagRef // 同一玩家的背包引用。
}

func (h *hero) upgrade(c actor.Context, n int64) (int64, error) {
	return h.bag.consume(c, n)
}

var (
	playerRef = actor.Ref{Kind: "mote.cluster.v1.PlayerActor", ID: 10001}
	heroRef   = actor.Ref{Kind: "mote.cluster.v1.HeroActor", ID: 10001}
	gateway   = actor.Ref{Kind: "mote.cluster.v1.SessionActor", ID: 80001}
	inventory = bagRef{10001}
)

func playerRequest() actor.Request {
	return actor.Request{
		Self: playerRef, Origin: gateway, RequestID: 10,
		Members: map[actor.Ref]any{
			inventory.Ref(): new(bag),
			heroRef:         &hero{bag: inventory},
		},
	}
}

type link struct {
	next actor.Ref // 深层调用中下一个已激活的组员。
}

func (l *link) step(c actor.Context, n int) (int, error) {
	if l.next == (actor.Ref{}) {
		return n + 1, nil
	}
	return actor.Call(c, l.next, (*link).step, n+1)
}

func deepRequest(depth int) (actor.Request, actor.Ref) {
	req := playerRequest()
	var first actor.Ref
	for i := depth; i > 1; i-- {
		target := actor.Ref{Kind: fmt.Sprintf("mote.cluster.v1.Actor%d", i), ID: playerRef.ID}
		req.Members[target] = &link{next: first}
		first = target
	}
	return req, first
}

func TestRef(t *testing.T) {
	if reflect.TypeOf(inventory).Size() != 8 || inventory.Ref() != (actor.Ref{Kind: "mote.cluster.v1.BagActor", ID: 10001}) {
		t.Fatal(inventory.Ref())
	}
	for _, r := range []actor.Ref{{}, {Kind: "a..b", ID: 1}, {Kind: "a", ID: 0}, {Kind: "a", ID: -1}} {
		if r.Valid() {
			t.Fatalf("错误接受非法引用 %+v", r)
		}
	}
}

func TestReentryAndFrameReuse(t *testing.T) {
	var old actor.Context
	req := playerRequest()
	err := actor.Run(context.Background(), req, func(root actor.Context) error {
		for i := 0; i < 3; i++ {
			_, err := actor.Call(root, inventory.Ref(), func(_ *bag, b actor.Context, n int) (int, error) {
				if i > 0 {
					assertExpired(t, old)
				}
				old = b
				// 背包尚未返回，英雄再次进入同一背包必须被拒绝。
				_, err := actor.Call(b, heroRef, (*hero).upgrade, int64(1))
				if err != actor.ErrReentrant {
					t.Fatal(err)
				}
				return n, nil
			}, i)
			if err != nil {
				return err
			}
			assertExpired(t, old)
		}
		// 背包返回后，英雄可再次调用背包。
		total, err := actor.Call(root, heroRef, (*hero).upgrade, int64(3))
		if total != 3 {
			t.Fatal(total)
		}
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
}

func TestDepthAndRecovery(t *testing.T) {
	for _, depth := range []int{actor.MaxDepth, actor.MaxDepth + 1} {
		req, first := deepRequest(depth)
		err := actor.Run(context.Background(), req, func(c actor.Context) error {
			n, err := actor.Call(c, first, (*link).step, 1)
			if depth == actor.MaxDepth {
				if err != nil || n != depth {
					t.Fatal(n, err)
				}
			} else if err != actor.ErrDepth {
				t.Fatal("超出最大深度后仍允许调用", err)
			}
			_, err = inventory.consume(c, 1)
			return err
		})
		if err != nil {
			t.Fatal(err)
		}
	}
}

func TestErrorsAndPanic(t *testing.T) {
	failure := errors.New("道具不足")
	var stale actor.Context
	req := playerRequest()
	err := actor.Run(context.Background(), req, func(c actor.Context) error {
		if _, err := actor.Call(c, heroRef, (*bag).consume, int64(1)); err != actor.ErrActorType {
			t.Fatal(err)
		}
		if _, err := actor.Call(c, actor.Ref{}, (*bag).consume, int64(1)); err != actor.ErrInvalidRequest {
			t.Fatal(err)
		}
		if _, err := (bagRef{10002}).consume(c, 1); err != actor.ErrNotMember {
			t.Fatal("跨玩家调用应被拒绝", err)
		}
		if _, err := actor.Call(c, inventory.Ref(), func(_ *bag, b actor.Context, n int) (int, error) { return n, failure }, 1); err != failure {
			t.Fatal(err)
		}
		func() {
			defer func() {
				if recover() != failure {
					t.Fatal("panic 未原样传递")
				}
			}()
			_, _ = actor.Call(c, inventory.Ref(), func(_ *bag, b actor.Context, n int) (int, error) {
				stale = b
				panic(failure)
			}, 1)
		}()
		assertExpired(t, stale)
		_, err := inventory.consume(c, 1)
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	func() {
		defer func() {
			if recover() != failure {
				t.Fatal("根帧 panic 未原样传递")
			}
		}()
		_ = actor.Run(context.Background(), req, func(c actor.Context) error { stale = c; panic(failure) })
	}()
	assertExpired(t, stale)
}

func TestConcurrentUse(t *testing.T) {
	for _, earlyReturn := range []bool{false, true} {
		entered, release := make(chan struct{}), make(chan struct{})
		unblock := sync.OnceFunc(func() { close(release) })
		t.Cleanup(unblock)
		done := make(chan error, 1)
		var stale actor.Context
		err := actor.Run(context.Background(), playerRequest(), func(c actor.Context) error {
			stale = c
			// 故意违反同步约定，验证子帧执行期间不能再次取得父帧的资格。
			go func() {
				_, err := actor.Call(c, inventory.Ref(), func(_ *bag, b actor.Context, n int) (int, error) {
					close(entered)
					<-release
					return n, nil
				}, 0)
				done <- err
			}()
			select {
			case <-entered:
			case err := <-done:
				t.Fatalf("子调用没有进入处理方法 %v", err)
			}
			assertExpired(t, c)
			if earlyReturn {
				return nil
			}
			unblock()
			if err := <-done; err != nil {
				return err
			}
			_, err := inventory.consume(c, 1)
			return err
		})
		if earlyReturn {
			unblock()
			childErr := <-done
			if err != actor.ErrInactive || childErr != actor.ErrInactive {
				t.Fatal("未隔离错误退出的环境", err, childErr)
			}
		} else if err != nil {
			t.Fatal(err)
		}
		assertExpired(t, stale)
	}
}
