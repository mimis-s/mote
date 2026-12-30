package repo

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"time"

	"github.com/mimis-s/mote/framework/app"
	"github.com/mimis-s/mote/framework/config"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

type storageConfig struct {
	Directory string `yaml:"directory"` // 单机调试专用的角色目录。
	MongoURI  string `yaml:"mongo_uri"` // 可通过 MOTE_MONGO_URI 覆盖。
	Database  string `yaml:"database"`  // 账号和角色所在的数据库。
}

// 一个账号只有一个角色，创建时一次性写入，避免账号和角色各自提交。
type record struct {
	Account   string    `bson:"_id"`        // 规范化后的账号名，数据库保证唯一。
	PlayerID  int64     `bson:"player_id"`  // 持久化角色编号。
	Attack    int32     `bson:"attack"`     // 角色攻击力。
	CreatedAt time.Time `bson:"created_at"` // 创建时的真实时间。
}

type store struct {
	dir   string            // 本地开发使用单账号文件。
	users *mongo.Collection // 配置 MongoDB 时在多个 Player 节点间共享。
}

func (s *store) Constructor(file *config.Config) error {
	cfg, err := config.Read[storageConfig](file, "player")
	if err != nil {
		return err
	}
	if cfg.Directory != "" {
		if cfg.MongoURI != "" || cfg.Database != "" {
			return errors.New("player: 只能选择一种存储方式")
		}
		s.dir = cfg.Directory
		return nil
	}
	if uri := os.Getenv("MOTE_MONGO_URI"); uri != "" {
		cfg.MongoURI = uri
	}
	if cfg.MongoURI == "" || cfg.Database == "" {
		return errors.New("player: 缺少 MongoDB 地址或数据库名")
	}
	client, err := mongo.Connect(options.Client().ApplyURI(cfg.MongoURI).SetServerSelectionTimeout(4 * time.Second))
	if err != nil {
		return errors.New("player: MongoDB 配置无效")
	}
	s.users = client.Database(cfg.Database).Collection("players")
	return nil
}

var _ app.Component = (*store)(nil)

func (s *store) Init(context.Context) error { return nil }
func (s *store) Stop(context.Context) error { return s.Close() }

func (s *store) Start(ctx context.Context) error {
	if s.users == nil {
		return os.MkdirAll(s.dir, 0700)
	}
	_, err := s.users.Indexes().CreateOne(ctx, mongo.IndexModel{Keys: bson.D{{Key: "player_id", Value: 1}}, Options: options.Index().SetUnique(true)})
	if err != nil {
		return err
	}
	_, err = s.users.Database().Collection("player_inbox").Indexes().CreateOne(ctx, mongo.IndexModel{
		Keys: bson.D{{Key: "player_id", Value: 1}, {Key: "confirmed", Value: 1}, {Key: "event_id", Value: 1}},
	})
	return err
}

func (s *store) Close() error {
	if s.users == nil {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return s.users.Database().Client().Disconnect(ctx)
}

// 仅允许已经规范化的账号参与文件路径拼接。
func (s *store) path(name string) string { return filepath.Join(s.dir, "player_"+name+".json") }

func (s *store) load(ctx context.Context, name string) (*record, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if !validName.MatchString(name) {
		return nil, ErrInvalidAccount
	}
	var r record
	if s.users != nil {
		fields := bson.M{"_id": 1, "player_id": 1, "attack": 1}
		err := s.users.FindOne(ctx, bson.M{"_id": name}, options.FindOne().SetProjection(fields)).Decode(&r)
		if errors.Is(err, mongo.ErrNoDocuments) {
			return nil, nil
		}
		if err != nil {
			return nil, err
		}
	} else {
		data, err := os.ReadFile(s.path(name))
		if errors.Is(err, os.ErrNotExist) {
			return nil, nil
		}
		if err != nil {
			return nil, err
		}
		if err = json.Unmarshal(data, &r); err != nil {
			return nil, err
		}
	}
	if r.Account != name || r.PlayerID <= 0 || r.Attack <= 0 {
		return nil, errors.New("player: 存档损坏")
	}
	return &r, nil
}

// 在数据库内同时校验归属并裁剪字段，避免把其他存档数据传给战斗逻辑。
func (s *store) readAttack(ctx context.Context, name string, id int64) (int32, error) {
	if s.users == nil {
		r, err := s.load(ctx, name)
		if err != nil {
			return 0, err
		}
		if r == nil || r.PlayerID != id {
			return 0, ErrNotFound
		}
		return r.Attack, nil
	}
	var result struct {
		Attack int32 `bson:"attack"` // 挑战只读取攻击力。
	}
	filter := bson.M{"_id": name, "player_id": id}
	fields := bson.M{"_id": 0, "attack": 1}
	err := s.users.FindOne(ctx, filter, options.FindOne().SetProjection(fields)).Decode(&result)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return 0, ErrNotFound
	}
	if err != nil {
		return 0, err
	}
	if result.Attack <= 0 {
		return 0, errors.New("player: 存档损坏")
	}
	return result.Attack, nil
}

// 唯一键或原子链接保证已有存档不会被并发登录覆盖。
func (s *store) create(ctx context.Context, r *record) (bool, error) {
	if !validName.MatchString(r.Account) {
		return false, ErrInvalidAccount
	}
	if s.users != nil {
		_, err := s.users.InsertOne(ctx, r)
		if mongo.IsDuplicateKeyError(err) {
			return false, nil
		}
		return err == nil, err
	}
	return createFile(ctx, s.dir, s.path(r.Account), r)
}

func createFile(ctx context.Context, dir, path string, value any) (bool, error) {
	f, err := os.CreateTemp(dir, ".creating-*")
	if err != nil {
		return false, err
	}
	defer os.Remove(f.Name())
	err = json.NewEncoder(f).Encode(value)
	if err == nil {
		err = f.Sync()
	}
	if err = errors.Join(err, f.Close()); err != nil {
		return false, err
	}
	if err = ctx.Err(); err != nil {
		return false, err
	}
	err = os.Link(f.Name(), path)
	if errors.Is(err, os.ErrExist) {
		return false, nil
	}
	return err == nil, err
}
