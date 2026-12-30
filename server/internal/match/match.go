// Package match 管理排队和开局交接，不持有战斗状态。
package match

import (
	"context"
	"log/slog"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/mimis-s/mote/framework/actor"
	"github.com/mimis-s/mote/framework/app"
	"github.com/mimis-s/mote/framework/di"
	"github.com/mimis-s/mote/framework/logger"
	"github.com/mimis-s/mote/framework/registry"
	"github.com/mimis-s/mote/framework/router"
	"github.com/mimis-s/mote/server/internal/contest"
	"github.com/mimis-s/mote/server/internal/gen/actorpb"
	"github.com/mimis-s/mote/server/internal/gen/gamepb"
)

const (
	seats     = contest.Capacity
	humanOnly = 2 * time.Second
	waitLimit = 10 * time.Second
)

type Service struct{}

func (Service) Name() string { return "match" }

func (Service) Register(scope *di.Container) error {
	return scope.Add(di.ScopeProvide(actor.LimitSection("match_limits")))
}

func (Service) Declare() (app.Declaration, error) {
	return actor.Declare(router.Balanced, actor.Definition{
		Role: actor.Public, Strategy: actor.Keyed, Capacity: 512,
		Members: []actor.Member{actorpb.MatchFactory(newMatch)},
	})
}

type dependencies struct {
	Registry *registry.Registry // 查询已发布的战斗节点。
	Store    *contest.Store     // 比赛元数据及玩家索引。
	Log      *logger.Logger     // 节点日志。
}

type Match struct {
	reg     *registry.Registry          // 节点目录。
	store   *contest.Store              // 比赛存储。
	log     *slog.Logger                // 匹配日志。
	mu      sync.Mutex                  // 串行化邮箱请求和自主开局时钟。
	waiting map[gamepb.MatchMode]*queue // 各玩法正在接收玩家的队列。
	members map[int64]*queue            // 同一个人只能在一个队列中。
	pending map[int64]*queue            // 已锁定名单、等待发布的比赛。
	next    int                         // 轮询战斗节点，只由开局循环访问。
	cancel  context.CancelFunc          // 停止开局时钟。
	done    chan struct{}               // 等待发布循环结束。
}

type queue struct {
	id      int64              // 首次入队的请求编号，全局唯一。
	mode    gamepb.MatchMode   // 队列玩法。
	created time.Time          // 首位真人入队时刻。
	players map[int64]struct{} // 去重后的真人名单。
	retry   time.Time          // 下一次发布尝试时间。
}

func newMatch(_ context.Context, id int64, deps *dependencies) (*Match, error) {
	if id != 1 {
		return nil, actor.ErrForbidden
	}
	ctx, cancel := context.WithCancel(context.Background())
	m := &Match{
		reg: deps.Registry, store: deps.Store, log: deps.Log.With("service", "match"),
		waiting: make(map[gamepb.MatchMode]*queue), members: make(map[int64]*queue),
		pending: make(map[int64]*queue), cancel: cancel, done: make(chan struct{}),
	}
	go m.run(ctx)
	return m, nil
}

func (m *Match) Close() error { m.cancel(); <-m.done; return nil }

func (m *Match) run(ctx context.Context) {
	defer close(m.done)
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-ticker.C:
			m.mu.Lock()
			for _, q := range m.waiting {
				m.seal(q, now)
			}
			// 锁定后的名单不可修改。把发布移出临界区，避免 Redis 写入阻塞其他玩家入队。
			var due []*queue
			for _, q := range m.pending {
				if !now.Before(q.retry) {
					due = append(due, q)
				}
			}
			m.mu.Unlock()
			for _, q := range due {
				if ctx.Err() != nil {
					return
				}
				attempt, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
				err := m.publish(attempt, q)
				cancel()
				if err != nil && now.Sub(q.created) < contest.Grace {
					q.retry = now.Add(time.Second)
					m.log.Warn("开局发布失败，保留名单重试", "match_id", q.id, "error", err)
					break
				}
				if err != nil {
					m.log.Error("匹配超时，释放队列", "match_id", q.id, "error", err)
				}
				m.mu.Lock()
				delete(m.pending, q.id)
				for id := range q.players {
					delete(m.members, id)
				}
				m.mu.Unlock()
			}
		}
	}
}

// 由匹配服选定一个已公布 KCP 地址的实例，同一局的所有查询都取已保存的落点。
func (m *Match) publish(ctx context.Context, q *queue) error {
	view, err := m.reg.Snapshot()
	if err != nil || view.Count("match") != 1 {
		return actor.ErrBusy
	}
	n := view.Count("battle")
	for i := 0; i < n; i++ {
		index := (m.next + i) % n
		target, _ := view.At("battle", index)
		endpoint, err := m.store.Endpoint(ctx, target.InstanceID)
		if err != nil || endpoint == "" {
			continue
		}
		ids := make([]int64, 0, len(q.players))
		for id := range q.players {
			ids = append(ids, id)
		}
		slices.Sort(ids)
		meta := &contest.Meta{
			ID: q.id, Mode: q.mode, Players: ids, Bots: seats - len(ids),
			Seed: uint32(uint64(q.id) ^ uint64(q.id)>>32), Started: time.Now().UnixMilli(),
			Instance: target.InstanceID, Endpoint: endpoint,
		}
		if err := m.store.Publish(ctx, meta); err != nil {
			return err
		}
		m.next = index + 1
		m.log.Info("比赛已发布", "match_id", q.id, "humans", len(ids), "bots", meta.Bots, "battle", target.InstanceID)
		return nil
	}
	return contest.ErrUnavailable
}

func (m *Match) Update(ctx actor.Context, cmd *gamepb.ReqMatch) (*gamepb.RespMatch, error) {
	id := ctx.Origin().ID
	if id <= 0 || ctx.Caller().Kind != actorpb.PlayerKind || ctx.Caller().ID != id || ctx.Self().ID != 1 {
		return nil, actor.ErrForbidden
	}
	view, err := m.reg.Snapshot()
	if err != nil || view.Count("match") != 1 {
		return nil, actor.ErrBusy
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if cmd.GetAction() == gamepb.MatchAction_JOIN && m.members[id] == nil {
		meta, err := m.store.Lookup(ctx, id)
		if err != nil {
			return nil, err
		}
		if meta != nil {
			return meta.Status(), nil
		}
		if view.Count("battle") == 0 {
			return nil, actor.ErrBusy
		}
	}
	return m.update(time.Now(), id, ctx.RequestID(), cmd)
}

func (q *queue) bots(now time.Time) int {
	elapsed := min(waitLimit-humanOnly, max(time.Duration(0), now.Sub(q.created)-humanOnly))
	return int(elapsed * (seats - 1) / (waitLimit - humanOnly))
}

func (m *Match) seal(q *queue, now time.Time) {
	if len(q.players)+q.bots(now) >= seats && m.waiting[q.mode] == q {
		delete(m.waiting, q.mode)
		m.pending[q.id] = q
	}
}

func (m *Match) update(now time.Time, id, requestID int64, cmd *gamepb.ReqMatch) (*gamepb.RespMatch, error) {
	q := m.members[id]
	switch cmd.GetAction() {
	case gamepb.MatchAction_CANCEL:
		if q == nil || cmd.Mode != 0 || cmd.MatchId != strconv.FormatInt(q.id, 10) {
			return nil, actor.ErrInvalidRequest
		}
		m.seal(q, now)
		if m.pending[q.id] != nil {
			return nil, actor.ErrInvalidRequest
		}
		delete(m.members, id)
		delete(q.players, id)
		if len(q.players) == 0 {
			delete(m.waiting, q.mode)
		}
		return &gamepb.RespMatch{}, nil
	case gamepb.MatchAction_JOIN:
		if requestID <= 0 || cmd.MatchId != "" || (cmd.Mode != gamepb.MatchMode_FIREARMS && cmd.Mode != gamepb.MatchMode_BLADES) || (q != nil && q.mode != cmd.Mode) {
			return nil, actor.ErrInvalidRequest
		}
	default:
		return nil, actor.ErrInvalidRequest
	}
	if q == nil {
		if waiting := m.waiting[cmd.Mode]; waiting != nil {
			m.seal(waiting, now)
		}
		q = m.waiting[cmd.Mode]
		if q == nil {
			q = &queue{id: requestID, mode: cmd.Mode, created: now, players: make(map[int64]struct{})}
			m.waiting[q.mode] = q
		}
		m.members[id] = q
		q.players[id] = struct{}{}
	}
	m.seal(q, now)
	return &gamepb.RespMatch{MatchId: strconv.FormatInt(q.id, 10), Mode: q.mode, Phase: gamepb.MatchPhase_QUEUED, Humans: uint32(len(q.players)), Bots: uint32(min(seats-len(q.players), q.bots(now))), RemainingMs: uint32(max(time.Duration(0), waitLimit-now.Sub(q.created)).Milliseconds())}, nil
}
