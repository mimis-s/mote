// Package contest 管理比赛元数据、玩家归属和一次性入场凭证。战斗帧与玩家存档不经过这里。
package contest

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"strconv"
	"time"

	"github.com/mimis-s/mote/framework/registry"
	"github.com/mimis-s/mote/server/internal/gen/gamepb"
	"github.com/redis/go-redis/v9"
)

const (
	Capacity = 60
	Grace    = 30 * time.Second
	Lifetime = 6 * time.Minute // 覆盖五轮缩圈、最终伤害和结算保留期。
)

var ErrUnavailable = errors.New("contest: 比赛服务不可用")

type Meta struct {
	ID       int64            // 比赛编号。
	Mode     gamepb.MatchMode // 玩法。
	Players  []int64          // 已锁定的真人名单。
	Bots     int              // 机器人数量。
	Seed     uint32           // 地图种子。
	Started  int64            // 匹配完成的 Unix 毫秒。
	Instance string           // 战斗服的本次进程身份。
	Endpoint string           // 客户端直连的 KCP 地址。
}

func (m *Meta) Status() *gamepb.RespMatch {
	if m == nil {
		return &gamepb.RespMatch{}
	}
	return &gamepb.RespMatch{MatchId: strconv.FormatInt(m.ID, 10), Mode: m.Mode, Phase: gamepb.MatchPhase_PLAYING, Humans: uint32(len(m.Players)), Bots: uint32(m.Bots)}
}

type Store struct {
	db     redis.UniversalClient // 节点共享的比赛专用连接池。
	prefix string                // 同一注册域内的原子操作使用相同哈希槽。
}

type dependencies struct {
	Config registry.Config // 复用业务注册域和 Redis 连接配置。
}

func (s *Store) Constructor(deps dependencies) error {
	cfg := deps.Config
	ns := cfg.Namespace
	if ns == "" {
		ns = "mote"
	}
	s.prefix = ns + ":{contest}:"
	c := cfg.Redis
	if len(c.Addrs) > 0 {
		s.db = redis.NewUniversalClient(&redis.UniversalOptions{Addrs: c.Addrs, Username: c.Username, Password: c.Password, DB: c.DB, ContextTimeoutEnabled: true})
	}
	return nil
}

func (s *Store) Close() error {
	if s.db == nil {
		return nil
	}
	return s.db.Close()
}

func (s *Store) Enabled() bool { return s.db != nil }

func (s *Store) key(kind string, id int64) string {
	return s.prefix + kind + ":" + strconv.FormatInt(id, 10)
}

func (s *Store) Advertise(ctx context.Context, instance, endpoint string) error {
	return s.db.Set(ctx, s.prefix+"host:"+instance, endpoint, 15*time.Second).Err()
}

func (s *Store) Endpoint(ctx context.Context, instance string) (string, error) {
	return s.db.Get(ctx, s.prefix+"host:"+instance).Result()
}

func (s *Store) Withdraw(ctx context.Context, instance string) error {
	return s.db.Del(ctx, s.prefix+"host:"+instance).Err()
}

// 原子检查所有席位，写入一份元数据和每人的反向索引，最后广播。响应丢失后重试不会重复通知。
var publish = redis.NewScript(`
if redis.call("EXISTS",KEYS[1])==1 then return 1 end
if redis.call("GET",KEYS[2])~=ARGV[6] then return 0 end
for i=3,#KEYS do
 if redis.call("EXISTS",KEYS[i])==1 then return 0 end
end
redis.call("SET",KEYS[1],ARGV[1],"EX",ARGV[2])
for i=3,#KEYS do redis.call("SET",KEYS[i],ARGV[3],"EX",ARGV[4]) end
redis.call("PUBLISH",ARGV[5],ARGV[1])
return 1`)

func (s *Store) Publish(ctx context.Context, m *Meta) error {
	body, err := json.Marshal(m)
	if err != nil {
		return err
	}
	keys := []string{s.key("meta", m.ID), s.prefix + "host:" + m.Instance}
	for _, id := range m.Players {
		keys = append(keys, s.key("player", id))
	}
	ok, err := publish.Run(ctx, s.db, keys, body, int(Lifetime/time.Second), m.ID, int(Grace/time.Second), s.prefix+"ready", m.Endpoint).Bool()
	if err == nil && !ok {
		return ErrUnavailable
	}
	return err
}

func (s *Store) Subscribe(ctx context.Context, topic string) (*redis.PubSub, error) {
	sub := s.db.Subscribe(ctx, s.prefix+topic)
	if _, err := sub.Receive(ctx); err != nil {
		_ = sub.Close()
		return nil, err
	}
	return sub, nil
}

func (s *Store) Lookup(ctx context.Context, id int64) (*Meta, error) {
	if !s.Enabled() {
		return nil, ErrUnavailable
	}
	mid, err := s.db.Get(ctx, s.key("player", id)).Int64()
	if errors.Is(err, redis.Nil) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	data, err := s.db.Get(ctx, s.key("meta", mid)).Bytes()
	if err != nil {
		return nil, err
	}
	var meta Meta
	if json.Unmarshal(data, &meta) != nil || meta.ID != mid {
		return nil, ErrUnavailable
	}
	return &meta, nil
}

var issue = redis.NewScript(`
if redis.call("GET",KEYS[1])~=ARGV[1] or redis.call("GET",KEYS[2])~=ARGV[2] then return 0 end
redis.call("SET",KEYS[3],ARGV[3],"EX",10)
redis.call("SET",KEYS[4],ARGV[1]..":"..ARGV[4],"EX",10)
return 1`)

// Query 每次根据登录身份重新查询。凭证只交给本人，广播中不含凭证。
func (s *Store) Query(ctx context.Context, id int64) (*gamepb.RespGetMatch, error) {
	m, err := s.Lookup(ctx, id)
	if err != nil {
		return nil, err
	}
	if m == nil {
		return &gamepb.RespGetMatch{Status: m.Status()}, nil
	}
	token := make([]byte, 32)
	if _, err := rand.Read(token); err != nil {
		return nil, err
	}
	key := hex.EncodeToString(token)
	keys := []string{s.key("player", id), s.prefix + "host:" + m.Instance, s.prefix + "ticket:" + key, s.key("pending", id)}
	ok, err := issue.Run(ctx, s.db, keys, m.ID, m.Endpoint, id, key).Bool()
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, ErrUnavailable
	}
	return &gamepb.RespGetMatch{Status: m.Status(), KcpEndpoint: m.Endpoint, Ticket: token, StartedAtMs: m.Started, MapSeed: m.Seed}, nil
}

var redeem = redis.NewScript(`
if redis.call("GET",KEYS[1])~=ARGV[1] or redis.call("GET",KEYS[2])~=ARGV[3]..":"..ARGV[2] or redis.call("GET",KEYS[3])~=ARGV[3] then return 0 end
redis.call("DEL",KEYS[1],KEYS[2])
redis.call("SET",KEYS[4],ARGV[2],"EX",ARGV[4])
redis.call("EXPIRE",KEYS[3],ARGV[4])
return 1`)

type Access struct {
	Meta   *Meta  // 仅入场时读取一次的开局数据。
	Player int64  // 经凭证验证的玩家编号。
	key    string // 用于校验战斗连接是否被替换。
}

func (s *Store) Redeem(ctx context.Context, instance string, token []byte) (*Access, error) {
	key := hex.EncodeToString(token)
	ticket := s.prefix + "ticket:" + key
	id, err := s.db.Get(ctx, ticket).Int64()
	if err != nil {
		return nil, err
	}
	if id <= 0 {
		return nil, ErrUnavailable
	}
	m, err := s.Lookup(ctx, id)
	if err != nil {
		return nil, err
	}
	if m == nil || m.Instance != instance {
		return nil, ErrUnavailable
	}
	keys := []string{ticket, s.key("pending", id), s.key("player", id), s.key("active", id)}
	ok, err := redeem.Run(ctx, s.db, keys, id, key, m.ID, int(Grace/time.Second)).Bool()
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, ErrUnavailable
	}
	return &Access{Meta: m, Player: id, key: key}, nil
}

var refresh = redis.NewScript(`
if redis.call("GET",KEYS[1])~=ARGV[1] or redis.call("GET",KEYS[2])~=ARGV[2] or redis.call("EXISTS",KEYS[3])==0 then return 0 end
redis.call("EXPIRE",KEYS[1],ARGV[3])
redis.call("EXPIRE",KEYS[2],ARGV[3])
return 1`)

// 保活独立于战斗帧率。旧连接不能续期新连接或另一场比赛。
func (s *Store) Refresh(ctx context.Context, a *Access) bool {
	keys := []string{s.key("player", a.Player), s.key("active", a.Player), s.key("meta", a.Meta.ID)}
	ok, err := refresh.Run(ctx, s.db, keys, a.Meta.ID, a.key, int(Grace/time.Second)).Bool()
	return err == nil && ok
}

type Departure struct {
	Instance string // 仅所属战斗节点处理。
	Room     int64  // 离开的对局。
	Player   int64  // 弃权玩家。
}

var leave = redis.NewScript(`
if redis.call("GET",KEYS[1])~=ARGV[1] then return 0 end
redis.call("DEL",KEYS[1],KEYS[2],KEYS[3])
redis.call("PUBLISH",ARGV[2],ARGV[3])
return 1`)

func (s *Store) Leave(ctx context.Context, id, room int64) (bool, error) {
	if !s.Enabled() {
		return false, ErrUnavailable
	}
	m, err := s.Lookup(ctx, id)
	if err != nil || m == nil || m.ID != room {
		return false, err
	}
	body, _ := json.Marshal(Departure{Room: room, Player: id, Instance: m.Instance})
	keys := []string{s.key("player", id), s.key("pending", id), s.key("active", id)}
	return leave.Run(ctx, s.db, keys, room, s.prefix+"leave", body).Bool()
}
