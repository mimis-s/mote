package match

import (
	"testing"
	"time"

	"github.com/mimis-s/mote/server/internal/gen/gamepb"
)

func TestQueues(t *testing.T) {
	m := &Match{waiting: map[gamepb.MatchMode]*queue{}, members: map[int64]*queue{}, pending: map[int64]*queue{}}
	now := time.Unix(100, 0)
	join := func(id int64, mode gamepb.MatchMode) *gamepb.RespMatch {
		t.Helper()
		status, err := m.update(now, id, id+100, &gamepb.ReqMatch{Action: gamepb.MatchAction_JOIN, Mode: mode})
		if err != nil {
			t.Fatal(err)
		}
		return status
	}
	a := join(1, gamepb.MatchMode_BLADES)
	if b := join(1, a.Mode); b.Humans != 1 || b.MatchId != a.MatchId {
		t.Fatal("重复入队", b)
	}
	if _, err := m.update(now, 1, 4, &gamepb.ReqMatch{Action: gamepb.MatchAction_JOIN, Mode: gamepb.MatchMode_FIREARMS}); err == nil {
		t.Fatal("重复跨玩法入队")
	}
	for i := int64(2); i <= 62; i++ {
		join(i, gamepb.MatchMode_FIREARMS)
	}
	if len(m.pending) != 1 || len(m.pending[102].players) != 60 || len(m.waiting[gamepb.MatchMode_FIREARMS].players) != 1 {
		t.Fatal("满员没有独立锁定名单")
	}
	if _, err := m.update(now, 2, 1, &gamepb.ReqMatch{Action: gamepb.MatchAction_CANCEL, MatchId: "102"}); err == nil {
		t.Fatal("取消了已锁定的席位")
	}
	now = now.Add(6 * time.Second)
	if n := join(1, a.Mode).Bots; n != 29 {
		t.Fatal(n)
	}
	now = now.Add(4 * time.Second)
	m.seal(m.members[1], now)
	if m.pending[101] == nil || join(99, a.Mode).MatchId == a.MatchId {
		t.Fatal("超时未锁定名单")
	}
}
