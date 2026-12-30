package battle

import (
	"context"
	"math"
	"math/rand/v2"
	"slices"
	"strconv"
	"time"

	"github.com/mimis-s/mote/framework/actor"
	"github.com/mimis-s/mote/server/internal/contest"
	"github.com/mimis-s/mote/server/internal/gen/gamepb"
)

const (
	reconnectGrace = contest.Grace
	step           = 50 * time.Millisecond
	mapSize        = 16000 // 联调地图边长 160 米，坐标单位为厘米。
	initialRadius  = mapSize / 2
	spawnRadius    = initialRadius * 7 / 10 // 开局留出移动空间，避免角色贴着地图边缘出生。
	speed          = 600                    // 每秒移动六米。
)

type room struct {
	id    string            // 本局的业务编号。
	mode  gamepb.MatchMode  // 武器规则。
	phase gamepb.MatchPhase // 当前阶段。
	seed  uint32            // 本局地图种子。

	started       time.Time          // 固定步长模拟的时间原点。
	finished      time.Time          // 结算保留期起点。
	humans        map[int64]*fighter // 仍可恢复对局的真人。
	initialHumans int                // 开局时的真人数量。
	actors        []*fighter         // 固定落位顺序，退出后不重用槽位。
	tick          uint32             // 已结算的服务端步数。
	abandoned     map[int64]bool     // 首位玩家进场前已弃权的席位。
	winner        string             // 最后存活者的编号。
}

type fighter struct {
	id       int64     // 真人编号或局内机器人编号。
	lastSeen time.Time // 最近一次战斗连接同步的时刻。
	x, y     float64   // 服务器持有的位置。
	dx, dy   float64   // 最近一次有效移动方向。
	stop     uint32    // 输入失联后停止移动的步号。
	hp       int       // 剩余生命。
}

// 每个对局编号独占一个邮箱。房间只使用开局参数和实时输入。
func newRoom(_ context.Context, id int64, _ *dependencies) (*room, error) {
	return &room{id: strconv.FormatInt(id, 10)}, nil
}

// 第一条通过验证的连接用比赛元数据建房。重连只核对开局参数，不重置战斗状态。
func (r *room) enter(now time.Time, m *contest.Meta, id int64) error {
	if m == nil || r.id != strconv.FormatInt(m.ID, 10) || len(m.Players) == 0 || len(m.Players) > contest.Capacity || m.Bots != contest.Capacity-len(m.Players) ||
		(m.Mode != gamepb.MatchMode_FIREARMS && m.Mode != gamepb.MatchMode_BLADES) {
		return actor.ErrInvalidRequest
	}
	var prev int64
	for _, p := range m.Players {
		if p <= prev {
			return actor.ErrInvalidRequest
		}
		prev = p
	}
	if !slices.Contains(m.Players, id) {
		return actor.ErrForbidden
	}
	if r.phase == gamepb.MatchPhase_IDLE {
		age := max(int64(0), now.UnixMilli()-m.Started)
		if age >= reconnectGrace.Milliseconds() {
			return actor.ErrForbidden
		}
		at := now.Add(-time.Duration(age) * time.Millisecond)
		r.mode, r.seed = m.Mode, m.Seed
		r.humans = make(map[int64]*fighter, len(m.Players))
		for _, p := range m.Players {
			r.humans[p] = &fighter{id: p, lastSeen: at}
		}
		r.start(at, m.Bots)
		for p := range r.abandoned {
			if f := r.humans[p]; f != nil {
				r.drop(f)
			}
		}
		r.abandoned = nil
	} else {
		if r.mode != m.Mode || r.seed != m.Seed || r.initialHumans != len(m.Players) {
			return actor.ErrInvalidRequest
		}
		for _, f := range r.actors {
			if f.id > 0 && !slices.Contains(m.Players, f.id) {
				return actor.ErrInvalidRequest
			}
		}
	}
	if r.humans[id] == nil {
		return actor.ErrForbidden
	}
	return nil
}

func (r *room) leave(id int64) {
	if r.phase == gamepb.MatchPhase_IDLE {
		if r.abandoned == nil {
			r.abandoned = make(map[int64]bool)
		}
		r.abandoned[id] = true
	} else if f := r.humans[id]; f != nil {
		r.drop(f)
	}
}

func (r *room) drop(f *fighter) {
	if r.phase == gamepb.MatchPhase_PLAYING {
		f.hp = 0
	}
	delete(r.humans, f.id)
}

func (r *room) update(now time.Time) {
	for _, f := range r.humans {
		if now.Sub(f.lastSeen) >= reconnectGrace || (r.phase == gamepb.MatchPhase_FINISHED && now.Sub(r.finished) >= reconnectGrace) {
			r.drop(f)
		}
	}
	if r.phase == gamepb.MatchPhase_PLAYING && len(r.humans) > 0 {
		r.advance(now)
	}
}

func (r *room) sync(now time.Time, id int64, input *gamepb.ReqBattleInput) (*gamepb.RespBattleSnapshot, error) {
	if input == nil || len(input.Ticket) != 0 || input.MoveX < -100 || input.MoveX > 100 || input.MoveY < -100 || input.MoveY > 100 ||
		(input.Seq == 0 && (input.MoveX != 0 || input.MoveY != 0)) {
		return nil, actor.ErrInvalidRequest
	}
	r.update(now)
	f := r.humans[id]
	if f == nil {
		return nil, actor.ErrForbidden
	}
	f.lastSeen = now
	if input.Seq != 0 && r.phase == gamepb.MatchPhase_PLAYING && f.hp > 0 {
		f.dx, f.dy = float64(input.MoveX), float64(input.MoveY)
		f.stop = r.tick + 5
	}
	return r.snapshot(), nil
}

func (r *room) status() *gamepb.RespMatch {
	return &gamepb.RespMatch{MatchId: r.id, Mode: r.mode, Phase: r.phase, Humans: uint32(r.initialHumans), Bots: uint32(len(r.actors) - r.initialHumans)}
}

func (r *room) start(now time.Time, bots int) {
	r.phase, r.started, r.initialHumans = gamepb.MatchPhase_PLAYING, now, len(r.humans)
	seats := len(r.humans) + bots
	ids := make([]int64, 0, seats)
	for id := range r.humans {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	for _, id := range ids {
		r.actors = append(r.actors, r.humans[id])
	}
	for i := 1; len(r.actors) < seats; i++ {
		r.actors = append(r.actors, &fighter{id: -int64(i)})
	}
	rng := rand.New(rand.NewPCG(uint64(r.seed), 1))
	rng.Shuffle(seats, func(i, j int) { r.actors[i], r.actors[j] = r.actors[j], r.actors[i] })
	// 用黄金角沿圆盘均匀布点，避免纯随机出生造成大片空地或多人重叠。
	// 地图种子决定整体朝向和座位顺序，真人、机器人共用同一组出生点。
	rotation := rng.Float64() * 2 * math.Pi
	goldenAngle := math.Pi * (3 - math.Sqrt(5))
	for i, f := range r.actors {
		angle := rotation + float64(i)*goldenAngle
		radius := spawnRadius * math.Sqrt((float64(i)+0.5)/float64(seats))
		f.x, f.y = mapSize/2+radius*math.Cos(angle), mapSize/2+radius*math.Sin(angle)
		f.hp = 100
	}
}

// 每轮预留 30 秒移动，再用 30 秒收缩到下一圈。
func (r *room) radius() uint32 {
	radii := [...]uint32{initialRadius, initialRadius * 70 / 100, initialRadius * 44 / 100, initialRadius * 22 / 100, initialRadius * 8 / 100, 0}
	i := int(r.tick / 1200)
	if i >= len(radii)-1 {
		return 0
	}
	t := max(0, int(r.tick%1200)-600)
	return radii[i] - (radii[i]-radii[i+1])*uint32(t)/600
}

// 以服务器单调时钟补齐固定步长。同一时刻多少连接拉取快照都只推进一次。
func (r *room) advance(now time.Time) {
	target := uint32(now.Sub(r.started) / step)
	for r.tick < target && r.phase == gamepb.MatchPhase_PLAYING {
		r.tick++
		radius := float64(r.radius())
		alive := 0
		var last *fighter
		var closest *fighter
		best := math.Inf(1)
		for _, f := range r.actors {
			if f.hp <= 0 {
				continue
			}
			if f.id < 0 {
				// 机器人向安全区靠拢，同时沿切线移动，避免在圆心重叠。
				x, y := mapSize/2-f.x, mapSize/2-f.y
				if math.Hypot(x, y) > radius*0.65 {
					f.dx, f.dy = x, y
				} else {
					f.dx, f.dy = -y, x
				}
			} else if r.tick > f.stop {
				f.dx, f.dy = 0, 0
			}
			factor := (speed / 20.0) / max(100.0, math.Hypot(f.dx, f.dy))
			f.x = min(mapSize, max(0, f.x+f.dx*factor))
			f.y = min(mapSize, max(0, f.y+f.dy*factor))
			if r.tick%20 == 0 {
				distance := math.Hypot(f.x-mapSize/2, f.y-mapSize/2)
				if distance < best {
					closest, best = f, distance
				}
				if radius == 0 || distance > radius {
					f.hp = max(0, f.hp-20)
				}
			}
			if f.hp > 0 {
				alive++
				last = f
			}
		}
		if alive <= 1 {
			// 同一跳伤害会清场时，离圈心最近者保留一点生命。同距按本局随机落位顺序裁决。
			if alive == 0 && closest != nil {
				closest.hp, last = 1, closest
			}
			r.phase, r.finished = gamepb.MatchPhase_FINISHED, now
			if last != nil {
				r.winner = strconv.FormatInt(last.id, 10)
			}
		}
	}
}

func (r *room) snapshot() *gamepb.RespBattleSnapshot {
	out := &gamepb.RespBattleSnapshot{Status: r.status()}
	out.Tick, out.MapSeed, out.MapSize, out.SafeRadius, out.WinnerId = r.tick, r.seed, mapSize, r.radius(), r.winner
	out.Fighters = make([]*gamepb.Fighter, 0, len(r.actors))
	for _, f := range r.actors {
		out.Fighters = append(out.Fighters, &gamepb.Fighter{PlayerId: strconv.FormatInt(f.id, 10), Bot: f.id < 0, X: uint32(f.x), Y: uint32(f.y), Hp: uint32(f.hp)})
	}
	return out
}
