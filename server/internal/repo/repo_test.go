package repo_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/mimis-s/mote/framework/config"
	"github.com/mimis-s/mote/framework/di"
	"github.com/mimis-s/mote/server/internal/match"
	"github.com/mimis-s/mote/server/internal/repo"
	"go.mongodb.org/mongo-driver/v2/mongo"
)

// 通过业务包对外可见的接口测试，避免依赖内部存储结构。
func TestRepoAccess(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "player_hero.json")
	const data = `{"Account":"hero","PlayerID":71,"Attack":36,"CreatedAt":"2025-04-01T00:00:00Z","Other":"keep"}`
	if err := os.WriteFile(path, []byte(data), 0600); err != nil {
		t.Fatal(err)
	}
	cfg := filepath.Join(dir, "game.yaml")
	if err := os.WriteFile(cfg, []byte(fmt.Sprintf("player: {directory: %q}\n", filepath.ToSlash(dir))), 0600); err != nil {
		t.Fatal(err)
	}
	file, err := config.Load(cfg)
	if err != nil {
		t.Fatal(err)
	}
	node := di.NewNode()
	defer node.Close()
	if err := node.Add(di.Supply(file)); err != nil {
		t.Fatal(err)
	}
	player := node.Service("player")
	battleScope, matchScope := node.Service("battle"), node.Service("match")

	if err := (match.Service{}).Register(matchScope); err != nil {
		t.Fatal(err)
	}
	others := []*di.Container{node, node.Service("gateway"), battleScope, matchScope}
	if err := repo.RegisterPlayer(player, 20); err != nil {
		t.Fatal(err)
	}
	if err := node.Build(); err != nil {
		t.Fatal(err)
	}
	for _, scope := range others {
		if _, err := di.Resolve[*mongo.Client](scope); err == nil {
			t.Fatalf("%s 不应获得 MongoDB 客户端", scope.Name())
		}
		if _, err := di.Resolve[*mongo.Collection](scope); err == nil {
			t.Fatalf("%s 不应获得 MongoDB 集合", scope.Name())
		}
		if _, err := di.Resolve[repo.Login](scope); err == nil {
			t.Fatalf("%s 不应获得登录仓储", scope.Name())
		}
		if _, err := di.Resolve[repo.Combat](scope); err == nil {
			t.Fatalf("%s 不应获得战斗仓储", scope.Name())
		}
		if _, err := di.Resolve[repo.Inbox](scope); err == nil {
			t.Fatalf("%s 不应获得通知写入权限", scope.Name())
		}
	}
	if _, err := di.Resolve[*mongo.Client](player); err == nil {
		t.Fatal("不应暴露 MongoDB 客户端")
	}
	if _, err := di.Resolve[*mongo.Collection](player); err == nil {
		t.Fatal("不应暴露 MongoDB 集合")
	}
	login, err := di.Resolve[repo.Login](player)
	if err != nil {
		t.Fatal(err)
	}
	combat, err := di.Resolve[repo.Combat](player)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := combat.(repo.Login); ok {
		t.Fatal("战斗仓储不能通过类型断言取得创号能力")
	}
	if _, ok := login.(repo.Combat); ok {
		t.Fatal("登录仓储不能转换为战斗仓储")
	}
	ctx := context.Background()
	if _, err := login.Load(ctx, "other"); !errors.Is(err, repo.ErrNotFound) {
		t.Fatal("重连不得创建角色", err)
	}
	profile, created, err := login.LoadOrCreate(ctx, " HERO ")
	if err != nil || created || profile != (repo.Profile{Account: "hero", PlayerID: 71, Attack: 36}) {
		t.Fatalf("读取已有角色失败: %+v created=%v err=%v", profile, created, err)
	}
	if atk, err := combat.Attack(ctx, "hero", 71); err != nil || atk != 36 {
		t.Fatalf("读取攻击力失败: %d %v", atk, err)
	}
	for _, tc := range []struct {
		name string // 查询的账号。
		id   int64  // 请求者绑定的编号。
	}{{"hero", 72}, {"other", 71}, {"../hero", 71}, {"hero", 0}} {
		if atk, err := combat.Attack(ctx, tc.name, tc.id); atk != 0 || !errors.Is(err, repo.ErrNotFound) {
			t.Fatalf("错误归属返回了角色数据: %+v %d %v", tc, atk, err)
		}
	}
	if _, err := os.Stat(filepath.Join(dir, "player_other.json")); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("战斗读取不能创号")
	}
	inbox, err := di.Resolve[repo.Inbox](player)
	if err != nil {
		t.Fatal(err)
	}
	if err := inbox.Append(ctx, "hero", 72, 1, "通知"); !errors.Is(err, repo.ErrNotFound) {
		t.Fatal("错误收件人", err)
	}
	for range 2 {
		if err := inbox.Append(ctx, "hero", 71, 1, "通知"); err != nil {
			t.Fatal(err)
		}
	}
	if err := inbox.Append(ctx, "hero", 71, 1, "冲突"); err == nil {
		t.Fatal("同一编号不能确认不同内容")
	}
	if err := inbox.Confirm(ctx, 72, 1); !errors.Is(err, repo.ErrNotFound) {
		t.Fatal("不能确认其他玩家的通知", err)
	}
	for _, id := range []int64{10, 2} {
		if err := inbox.Append(ctx, "hero", 71, id, "通知"); err != nil {
			t.Fatal(err)
		}
	}
	for _, id := range []int64{1, 2, 10} {
		n, err := inbox.Next(ctx, 71)
		if err != nil || n == nil || n.EventID != id {
			t.Fatal("未按事件编号读取", n, err)
		}
		for range 2 {
			if err := inbox.Confirm(ctx, 71, id); err != nil {
				t.Fatal(err)
			}
		}
		if err := inbox.Append(ctx, "hero", 71, id, "通知"); err != nil {
			t.Fatal(err)
		}
	}
	if n, err := inbox.Next(ctx, 71); err != nil || n != nil {
		t.Fatal("已确认的重复通知重新进入收件箱", n, err)
	}
	if raw, err := os.ReadFile(path); err != nil || string(raw) != data {
		t.Fatal("已有存档被改写")
	}
}
