package repo

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/mimis-s/mote/framework/event"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

// Inbox 仅供 Player 保存、读取和确认通知，确认后保留原文以校验重复投递。
type Inbox interface {
	Append(ctx context.Context, account string, playerID, eventID int64, text string) error
	Next(ctx context.Context, playerID int64) (*Notice, error)
	Confirm(ctx context.Context, playerID, eventID int64) error
}

type inboxProvider struct{}

func (inboxProvider) Constructor(s *store) (Inbox, error) { return &inboxRepo{store: s}, nil }

type inboxRepo struct {
	store *store // 复用角色存储连接。
}

type Notice struct {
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
	n := Notice{Key: fmt.Sprintf("%d_%d", playerID, eventID), PlayerID: playerID, EventID: eventID, Text: text}
	// 通知本身即去重记录。重复投递只确认已保存的相同内容。
	var saved Notice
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

// Next 每次只读取一条。未确认的旧版本记录没有 confirmed 字段，也参与补发。
func (r *inboxRepo) Next(ctx context.Context, playerID int64) (*Notice, error) {
	if playerID <= 0 {
		return nil, event.ErrInvalid
	}
	s := r.store
	var n Notice
	if s.users != nil {
		err := s.users.Database().Collection("player_inbox").FindOne(ctx,
			bson.M{"player_id": playerID, "confirmed": nil},
			options.FindOne().SetSort(bson.D{{Key: "event_id", Value: 1}})).Decode(&n)
		if errors.Is(err, mongo.ErrNoDocuments) {
			return nil, nil
		}
		if err != nil {
			return nil, err
		}
	} else {
		path, err := s.nextFile(ctx, playerID)
		if err != nil || path == "" {
			return nil, err
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return nil, err
		}
		if err = json.Unmarshal(data, &n); err != nil {
			return nil, err
		}
		if path != filepath.Join(s.dir, "notice_"+n.Key+".json") {
			return nil, event.ErrInvalid
		}
	}
	if n.PlayerID != playerID || n.EventID <= 0 || n.Key != fmt.Sprintf("%d_%d", playerID, n.EventID) || len(n.Text) == 0 || len(n.Text) > 4096 {
		return nil, event.ErrInvalid
	}
	return &n, nil
}

// 单机调试目录保留不可变原文，用独立的 .ack 文件标记已确认。
func (s *store) nextFile(ctx context.Context, playerID int64) (string, error) {
	entries, err := os.ReadDir(s.dir)
	if err != nil {
		return "", err
	}
	prefix := fmt.Sprintf("notice_%d_", playerID)
	confirmed := make(map[string]bool)
	for _, entry := range entries {
		if name := entry.Name(); strings.HasPrefix(name, prefix) && strings.HasSuffix(name, ".ack") {
			confirmed[strings.TrimSuffix(name, ".ack")] = true
		}
	}
	var first int64
	var path string
	for _, entry := range entries {
		if err := ctx.Err(); err != nil {
			return "", err
		}
		name := entry.Name()
		if !strings.HasPrefix(name, prefix) || !strings.HasSuffix(name, ".json") || confirmed[name] {
			continue
		}
		id, err := strconv.ParseInt(strings.TrimSuffix(name[len(prefix):], ".json"), 10, 64)
		if err != nil || id <= 0 || (first != 0 && id >= first) {
			continue
		}
		first, path = id, filepath.Join(s.dir, name)
	}
	return path, nil
}

func (r *inboxRepo) Confirm(ctx context.Context, playerID, eventID int64) error {
	if playerID <= 0 || eventID <= 0 {
		return event.ErrInvalid
	}
	key := fmt.Sprintf("%d_%d", playerID, eventID)
	s := r.store
	if s.users != nil {
		result, err := s.users.Database().Collection("player_inbox").UpdateOne(ctx,
			bson.M{"_id": key, "player_id": playerID, "event_id": eventID}, bson.M{"$set": bson.M{"confirmed": true}})
		if err == nil && result.MatchedCount == 0 {
			return ErrNotFound
		}
		return err
	}
	path := filepath.Join(s.dir, "notice_"+key+".json")
	if _, err := os.Stat(path); errors.Is(err, os.ErrNotExist) {
		return ErrNotFound
	} else if err != nil {
		return err
	}
	_, err := createFile(ctx, s.dir, path+".ack", true)
	return err
}
