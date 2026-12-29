package clock

import (
	"context"
	"errors"
	"time"
)

var (
	ErrMissing  = errors.New("clock: shared snapshot missing")
	ErrInvalid  = errors.New("clock: invalid shared snapshot")
	ErrConflict = errors.New("clock: revision conflict")
	ErrPending  = errors.New("clock: scheduled change still pending")
	ErrReadOnly = errors.New("clock: changes disabled")
	ErrStopped  = errors.New("clock: cluster clock not running")
	ErrAhead    = errors.New("clock: local time ahead of shared timeline")
)

// Anchor 的时间戳统一使用 UTC Unix 毫秒，倍率沿用本地时钟的千分比。
type Anchor struct {
	RealMillis int64 `json:"real_ms"`     // 这段时间从何时开始生效。
	GameMillis int64 `json:"game_ms"`     // 生效时的游戏时间。
	Rate       int64 `json:"rate"`        // 运行倍率，零表示暂停。
	ResumeRate int64 `json:"resume_rate"` // 暂停前的非零倍率，供重启后恢复。
}

// Snapshot 是整个注册域共享的一份完整计划。下一次写入时才折叠已生效的 Next。
type Snapshot struct {
	Revision uint64 `json:"revision"` // CAS 版本，每次成功提交加一。
	Current  Anchor `json:"current"`  // 变更前的锚点。
	Next     Anchor `json:"next"`     // 到达 RealMillis 后采用的锚点，全零表示无变更。
}

// Store 保存整个计划。缺失时返回 ErrMissing，版本冲突时返回 ErrConflict。
type Store interface {
	Load(ctx context.Context) (Snapshot, error)
	CompareAndSwap(ctx context.Context, revision uint64, next Snapshot) error
}

// Notifier 广播时钟变更，订阅回调只需提供 Revision。每个节点都应收到通知，不能在节点间分摊消费。
// 通知只用于唤醒校准，丢失、乱序和重复不影响 Redis 中的计划。
type Notifier interface {
	Publish(context.Context, Snapshot) error
	Subscribe(context.Context, func(Snapshot)) (unsubscribe func(), err error)
}

func (a Anchor) valid() bool {
	return a.RealMillis > 0 && a.GameMillis > 0 && a.Rate >= 0 && a.Rate <= MaxRate &&
		a.ResumeRate > 0 && a.ResumeRate <= MaxRate && (a.Rate == 0 || a.ResumeRate == a.Rate)
}

func (a Anchor) at(now time.Time) time.Time {
	s := state{real: time.UnixMilli(a.RealMillis), game: time.UnixMilli(a.GameMillis).UTC(), rate: a.Rate}
	return s.at(now)
}

func (s Snapshot) valid() bool {
	if s.Revision == 0 || !s.Current.valid() {
		return false
	}
	if s.Next == (Anchor{}) {
		return true
	}
	return s.Next.valid() && s.Next.RealMillis > s.Current.RealMillis &&
		!time.UnixMilli(s.Next.GameMillis).Before(s.Current.at(time.UnixMilli(s.Next.RealMillis)))
}

func (s Snapshot) active(now time.Time) Anchor {
	if s.Next.RealMillis != 0 && now.UnixMilli() >= s.Next.RealMillis {
		return s.Next
	}
	return s.Current
}

// timeline 将跨进程的 UTC 锚点映射到本机单调时间，只在发布快照时创建。
type timeline struct {
	snapshot Snapshot  // 当前接受的完整计划。
	sample   time.Time // 首次同步时的本机墙钟与单调时钟。
	floor    time.Time // 接受新版本前已到达的游戏时间，防止迟到的减速导致回退。
}

func (l *timeline) wall(now time.Time) time.Time {
	return l.sample.UTC().Add(max(0, now.Sub(l.sample)))
}

func (l *timeline) at(now time.Time) time.Time {
	game := l.project(now)
	if game.Before(l.floor) {
		return l.floor
	}
	return game
}

func (l *timeline) project(now time.Time) time.Time {
	wall := l.wall(now)
	return l.snapshot.active(wall).at(wall)
}
