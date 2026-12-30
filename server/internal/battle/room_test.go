package battle

import (
	"context"
	"errors"
	"math"
	"testing"
	"time"

	"github.com/mimis-s/mote/framework/actor"
	"github.com/mimis-s/mote/server/internal/contest"
	"github.com/mimis-s/mote/server/internal/gen/gamepb"
)

func TestCompactMapSpawn(t *testing.T) {
	// 逐一检查所有席位，避免恰好抽到中心出生点时掩盖边缘玩家看不到人的问题。
	for seed := range uint32(32) {
		r := room{seed: seed, humans: map[int64]*fighter{1: {id: 1}}}
		r.start(time.Unix(100, 0), contest.Capacity-1)
		if r.radius() != mapSize/2 || len(r.actors) != contest.Capacity {
			t.Fatal("初始安全圈或人数错误")
		}
		for _, f := range r.actors {
			if math.Hypot(f.x-mapSize/2, f.y-mapSize/2) > float64(r.radius()) {
				t.Fatalf("席位 %d 出生在圈外", f.id)
			}
			nearby := 0
			for _, other := range r.actors {
				if other == f {
					continue
				}
				d := math.Hypot(f.x-other.x, f.y-other.y)
				if d < 500 {
					t.Fatalf("席位 %d 和 %d 相距不足 5 米", f.id, other.id)
				}
				if d <= 1900 {
					nearby++
				}
			}
			if nearby < 2 {
				t.Fatalf("席位 %d 周围 19 米以内只有 %d 人", f.id, nearby)
			}
		}
	}
}

func TestRoomClock(t *testing.T) {
	r, _ := newRoom(context.Background(), 101, nil)
	at := time.Unix(100, 0)
	cmd := &contest.Meta{ID: 101, Mode: gamepb.MatchMode_BLADES, Players: []int64{1, 2}, Bots: 58, Started: at.UnixMilli() - 135}
	if err := r.enter(at, cmd, 1); err != nil {
		t.Fatal(err)
	}
	req := &gamepb.ReqBattleInput{Seq: 1, MoveX: 100}
	if _, err := r.sync(at, 3, req); !errors.Is(err, actor.ErrForbidden) {
		t.Fatal("非本局玩家进入战斗", err)
	}
	if _, err := r.sync(at, 1, req); err != nil {
		t.Fatal(err)
	}
	tick := r.tick
	if tick != 2 {
		t.Fatal("应从两名真人和 58 名机器人补齐的时刻开始计时", tick)
	}
	f := r.humans[1]
	x := f.x
	for range 60 {
		if _, err := r.sync(at, 1, req); err != nil {
			t.Fatal(err)
		}
	}
	if f.x != x || r.tick != tick {
		t.Fatal("上行频率加速了模拟")
	}
	r.advance(at.Add(time.Second))
	if err := r.enter(at.Add(time.Second), cmd, 1); err != nil {
		t.Fatal(err)
	}
	cmd.Players = []int64{1, 3}
	if err := r.enter(at.Add(time.Second), cmd, 1); !errors.Is(err, actor.ErrInvalidRequest) {
		t.Fatal("重试不能更换名单", err)
	}
	if r.tick != tick+20 || f.x != x+150 {
		t.Fatal("移动未在 250 毫秒后停止", r.tick, f.x-x)
	}
	f.x, f.y = 0, 0
	r.humans[2].x, r.humans[2].y = mapSize/2, mapSize/2
	r.advance(at.Add(60 * time.Second))
	if f.hp != 0 || r.radius() != initialRadius*70/100 {
		t.Fatal("缩圈或淘汰错误", r.radius(), f.hp)
	}
	for _, p := range r.actors {
		if p.id != 2 {
			p.hp = 0
		}
	}
	r.advance(at.Add(61 * time.Second))
	if r.phase != gamepb.MatchPhase_FINISHED || r.winner != "2" {
		t.Fatal("未结算最后一名幸存者", r.winner)
	}
}

func TestFinalCircle(t *testing.T) {
	now := time.Now()
	r := room{phase: gamepb.MatchPhase_PLAYING, started: now, tick: 5999,
		actors: []*fighter{
			{id: 1, x: mapSize/2 + 5, y: mapSize / 2, hp: 20},
			{id: 2, x: mapSize/2 + 1, y: mapSize / 2, hp: 20},
		},
	}
	r.advance(now.Add(300 * time.Second))
	if r.winner != "2" || r.actors[0].hp != 0 || r.actors[1].hp != 1 {
		t.Fatal("决赛圈同帧淘汰时应由离圈心最近的玩家获胜")
	}
}

func TestRoomExpiry(t *testing.T) {
	r, _ := newRoom(context.Background(), 101, nil)
	now := time.Now()
	open := &contest.Meta{ID: 101, Mode: gamepb.MatchMode_BLADES, Players: []int64{1, 2}, Bots: 58, Started: now.UnixMilli()}
	if err := r.enter(now, open, 1); err != nil {
		t.Fatal(err)
	}
	if _, err := r.sync(now.Add(20*time.Second), 2, &gamepb.ReqBattleInput{}); err != nil {
		t.Fatal(err)
	}
	if _, err := r.sync(now.Add(31*time.Second), 1, &gamepb.ReqBattleInput{}); !errors.Is(err, actor.ErrForbidden) {
		t.Fatal("超时席位仍可恢复", err)
	}
	if _, err := r.sync(now.Add(31*time.Second), 2, &gamepb.ReqBattleInput{}); err != nil {
		t.Fatal(err)
	}
}
