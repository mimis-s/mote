package clock

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
)

// RedisStore 借用调用方的客户端，不接管连接池或节点租约。
type RedisStore struct {
	client redis.UniversalClient // 支持单机、哨兵和 Redis Cluster。
	key    string                // 每个注册域独立保存一份不带 TTL 的快照。
}

func NewRedisStore(client redis.UniversalClient, namespace string) (*RedisStore, error) {
	if client == nil || strings.TrimSpace(namespace) == "" || strings.ContainsAny(namespace, "{}") {
		return nil, fmt.Errorf("clock: Redis client and valid namespace required")
	}
	return &RedisStore{client: client, key: "{" + namespace + "}:clock:state"}, nil
}

// Initialize 仅在首次部署时显式调用。已有记录时返回 ErrConflict，永不覆盖。
func (r *RedisStore) Initialize(ctx context.Context) error {
	now := time.Now().UnixMilli()
	initial := Anchor{RealMillis: now, GameMillis: now, Rate: NormalRate, ResumeRate: NormalRate}
	return r.CompareAndSwap(ctx, 0, Snapshot{Revision: 1, Current: initial})
}

func (r *RedisStore) Load(ctx context.Context) (Snapshot, error) {
	values, err := r.client.HMGet(ctx, r.key, "revision", "snapshot").Result()
	if err != nil {
		return Snapshot{}, fmt.Errorf("clock: load: %w", err)
	}
	if values[0] == nil && values[1] == nil {
		return Snapshot{}, ErrMissing
	}
	rev, ok := values[0].(string)
	data, hasData := values[1].(string)
	var s Snapshot
	if !ok || !hasData || json.Unmarshal([]byte(data), &s) != nil || !s.valid() ||
		strconv.FormatUint(s.Revision, 10) != rev {
		return Snapshot{}, ErrInvalid
	}
	return s, nil
}

// 版本按十进制字符串比较，避免 Lua 浮点数丢失高位。只有显式初始化可以创建键。
var writeSnapshot = redis.NewScript(`
if redis.call('EXISTS', KEYS[1]) == 0 then
    if ARGV[1] ~= '0' then return -1 end
elseif ARGV[1] == '0' or redis.call('HGET', KEYS[1], 'revision') ~= ARGV[1] then
    return 0
end
redis.call('HSET', KEYS[1], 'revision', ARGV[2], 'snapshot', ARGV[3])
return 1
`)

func (r *RedisStore) CompareAndSwap(ctx context.Context, revision uint64, next Snapshot) error {
	if !next.valid() || next.Revision != revision+1 {
		return ErrInvalid
	}
	data, err := json.Marshal(next)
	if err != nil {
		return err
	}
	result, err := writeSnapshot.Run(ctx, r.client, []string{r.key}, revision, next.Revision, data).Int()
	if err != nil {
		return fmt.Errorf("clock: save: %w", err)
	}
	switch result {
	case 1:
		return nil
	case -1:
		return ErrMissing
	default:
		return ErrConflict
	}
}
