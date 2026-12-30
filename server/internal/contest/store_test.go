package contest

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/mimis-s/mote/server/internal/gen/gamepb"
	"github.com/redis/go-redis/v9"
)

func TestMatchOwnership(t *testing.T) {
	ctx := context.Background()
	db := miniredis.RunT(t)
	s := &Store{db: redis.NewClient(&redis.Options{Addr: db.Addr()}), prefix: "test:{contest}:"}
	defer s.Close()
	const player int64 = 9007199254740993
	m := &Meta{ID: player + 20, Mode: gamepb.MatchMode_BLADES, Players: []int64{player, player + 1}, Bots: 58, Instance: "b1", Endpoint: "localhost:8081", Started: time.Now().UnixMilli()}
	if err := s.Advertise(ctx, m.Instance, m.Endpoint); err != nil {
		t.Fatal(err)
	}
	if err := s.Publish(ctx, m); err != nil {
		t.Fatal(err)
	}
	if err := s.Publish(ctx, m); err != nil {
		t.Fatal("响应丢失后重试", err)
	}
	conflict := *m
	conflict.ID++
	conflict.Players = []int64{player, player + 2}
	if err := s.Publish(ctx, &conflict); !errors.Is(err, ErrUnavailable) {
		t.Fatal("重复分配同一玩家", err)
	}
	if info, err := s.Query(ctx, player+2); err != nil || info.Status.Phase != gamepb.MatchPhase_IDLE || len(info.Ticket) > 0 {
		t.Fatal("冲突后写入了部分席位", err)
	}
	query := func() *gamepb.RespGetMatch {
		t.Helper()
		r, err := s.Query(ctx, player)
		if err != nil || r.Status.MatchId != m.Status().MatchId || r.KcpEndpoint != m.Endpoint || len(r.Ticket) != 32 {
			t.Fatal("查回比赛失败", err)
		}
		return r
	}
	old, cur := query(), query()
	if _, err := s.Redeem(ctx, "b1", old.Ticket); err == nil {
		t.Fatal("旧凭证仍可兑换")
	}
	if _, err := s.Redeem(ctx, "b2", cur.Ticket); err == nil {
		t.Fatal("进入错误节点")
	}
	a, err := s.Redeem(ctx, "b1", cur.Ticket)
	if err != nil || a.Player != player || a.Meta.ID != m.ID {
		t.Fatal(err)
	}
	if _, err := s.Redeem(ctx, "b1", cur.Ticket); err == nil {
		t.Fatal("允许凭证重放")
	}
	next, err := s.Redeem(ctx, "b1", query().Ticket)
	if err != nil || s.Refresh(ctx, a) || !s.Refresh(ctx, next) {
		t.Fatal("旧连接可续期", err)
	}
	if ok, err := s.Leave(ctx, player, m.ID+1); err != nil || ok {
		t.Fatal("错误场次可以弃权", err)
	}
	if ok, err := s.Leave(ctx, player, m.ID); err != nil || !ok || s.Refresh(ctx, next) {
		t.Fatal("退出后可续期", err)
	}
	if err := s.Publish(ctx, m); err != nil {
		t.Fatal(err)
	}
	if meta, err := s.Lookup(ctx, player); err != nil || meta != nil {
		t.Fatal("重试恢复了已退出玩家", err)
	}
	db.FastForward(16 * time.Second)
	if _, err := s.Query(ctx, player+1); !errors.Is(err, ErrUnavailable) {
		t.Fatal("返回了失效战斗地址", err)
	}
	db.FastForward(Grace)
	if meta, err := s.Lookup(ctx, player+1); err != nil || meta != nil {
		t.Fatal("未入场席位未过期", err)
	}
}
