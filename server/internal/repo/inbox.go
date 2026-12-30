package repo

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"github.com/mimis-s/mote/framework/event"
	"go.mongodb.org/mongo-driver/v2/mongo"
)

// Inbox 只能追加通知。同一个玩家和事件编号只能对应一份内容。
type Inbox interface {
	Append(ctx context.Context, account string, playerID, eventID int64, text string) error
}

type inboxProvider struct{}

func (inboxProvider) Constructor(s *store) (Inbox, error) { return &inboxRepo{store: s}, nil }

type inboxRepo struct {
	store *store // 复用角色存储连接。
}

type notice struct {
	Key      string `bson:"_id"`       // 玩家编号和事件编号组成的唯一键。
	PlayerID int64  `bson:"player_id"` // 接收者。
	EventID  int64  `bson:"event_id"`  // 原始事件编号。
	Text     string `bson:"text"`      // 通知内容。
}

func (r *inboxRepo) Append(ctx context.Context, account string, playerID, eventID int64, text string) error {
	if playerID <= 0 || eventID <= 0 || len(text) == 0 || len(text) > 4096 {
		return event.ErrInvalid
	}
	s := r.store
	profile, err := s.load(ctx, account)
	if err != nil {
		return err
	}
	if profile == nil || profile.PlayerID != playerID {
		return ErrNotFound
	}
	n := notice{Key: fmt.Sprintf("%d_%d", playerID, eventID), PlayerID: playerID, EventID: eventID, Text: text}
	// 通知本身即去重记录。重复投递只确认已保存的相同内容。
	var saved notice
	if s.users != nil {
		col := s.users.Database().Collection("player_inbox")
		_, err = col.InsertOne(ctx, n)
		if !mongo.IsDuplicateKeyError(err) {
			return err
		}
		err = col.FindOne(ctx, map[string]any{"_id": n.Key}).Decode(&saved)
	} else {
		path := filepath.Join(s.dir, "notice_"+n.Key+".json")
		created, e := createFile(ctx, s.dir, path, n)
		if created || e != nil {
			return e
		}
		data, e := os.ReadFile(path)
		if e != nil {
			return e
		}
		err = json.Unmarshal(data, &saved)
	}
	if err != nil {
		return err
	}
	if saved != n {
		return errors.New("repo: 同一事件编号的通知内容冲突")
	}
	return nil
}
