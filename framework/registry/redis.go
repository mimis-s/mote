package registry

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"
)

// 四个键共享哈希标签，分别记录截止时间、所有者、已就绪节点和分配代次。
// 用 Redis 服务端时间判断过期，过期记录只占用固定编号空间，复用时原子覆盖。
const serverTime = `
local t = redis.call('TIME')
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
`

// 优先轮转编号，尽量避免立即复用刚释放的机器编号。
var acquireScript = redis.NewScript(serverTime + `
local first, last, ttl = tonumber(ARGV[1]), tonumber(ARGV[2]), tonumber(ARGV[3])
local count = last - first + 1
local cursor = tonumber(redis.call('GET', KEYS[4]) or '0') % count
for i = 0, count - 1 do
    local id = tostring(first + (cursor + i) % count)
    local expires = tonumber(redis.call('ZSCORE', KEYS[1], id) or '0')
    if expires <= now then
        redis.call('INCR', KEYS[4])
        local gen = redis.call('GET', KEYS[4])
        redis.call('HDEL', KEYS[3], id)
        redis.call('HSET', KEYS[2], id, ARGV[4] .. ':' .. gen)
        redis.call('ZADD', KEYS[1], now + ttl, id)
        return {id, gen}
    end
end
return {}
`)

// 过期租约不能被迟到的续租、发布和注销请求复活或覆盖。
var ownedScript = redis.NewScript(serverTime + `
local id, token, op = ARGV[1], ARGV[2], ARGV[3]
if redis.call('HGET', KEYS[2], id) ~= token then return 0 end
local expires = tonumber(redis.call('ZSCORE', KEYS[1], id) or '0')
if expires <= now then return 0 end
if op == 'renew' then
    redis.call('ZADD', KEYS[1], now + tonumber(ARGV[4]), id)
elseif op == 'publish' then
    redis.call('HSET', KEYS[3], id, ARGV[4])
elseif op == 'withdraw' then
    redis.call('HDEL', KEYS[3], id)
elseif op == 'release' then
    redis.call('HDEL', KEYS[3], id)
    redis.call('HDEL', KEYS[2], id)
    redis.call('ZREM', KEYS[1], id)
end
if op ~= 'renew' then redis.call('PUBLISH', ARGV[5], id) end
return 1
`)

// 在同一次读取中排除过期和未就绪的节点，避免先查编号、再查地址时发生换代。
var discoverScript = redis.NewScript(serverTime + `
local ids = redis.call('ZRANGEBYSCORE', KEYS[1], now + tonumber(ARGV[1]) + 1, '+inf')
local nodes = {}
for _, id in ipairs(ids) do
    local node = redis.call('HGET', KEYS[3], id)
    if node then
        table.insert(nodes, node)
        table.insert(nodes, tostring(tonumber(redis.call('ZSCORE', KEYS[1], id)) - now - tonumber(ARGV[1])))
    end
end
return nodes
`)

type redisBackend struct {
	channel string                // 发布与撤下通知所在频道。
	margin  time.Duration         // 本地剔除的安全余量。
	period  time.Duration         // 全量校准周期。
	ttl     int64                 // 续租有效期，单位为毫秒。
	client  redis.UniversalClient // 注册中心独占的 Redis 连接池。
	keys    []string              // 当前命名空间的固定同槽键。
}

func connectRedis(c Config) *redisBackend {
	tag := "{" + c.Namespace + "}:registry:"
	timeout := min(3*time.Second, c.RenewInterval)
	client := redis.NewUniversalClient(&redis.UniversalOptions{
		Addrs: c.Redis.Addrs, Username: c.Redis.Username, Password: c.Redis.Password, DB: c.Redis.DB,
		DialTimeout: timeout, ReadTimeout: timeout, WriteTimeout: timeout, ContextTimeoutEnabled: true,
		MaxRetries: -1,
	})
	return &redisBackend{channel: tag + "changes", margin: c.SafetyMargin, period: min(5*time.Second, c.RenewInterval), ttl: c.LeaseTTL.Milliseconds(), client: client, keys: []string{tag + "expires", tag + "owners", tag + "nodes", tag + "generation"}}
}

func (b *redisBackend) acquire(ctx context.Context, cfg Config, node *Node) (time.Time, error) {
	start := time.Now()
	res, err := acquireScript.Run(ctx, b.client, b.keys, cfg.MachineID.Min, cfg.MachineID.Max, cfg.LeaseTTL.Milliseconds(), node.InstanceID).Int64Slice()
	if err != nil {
		return start, fmt.Errorf("registry: allocate machine: %w", err)
	}
	if len(res) == 0 {
		return start, ErrExhausted
	}
	if len(res) != 2 || res[0] < int64(cfg.MachineID.Min) || res[0] > int64(cfg.MachineID.Max) || res[1] <= 0 {
		return start, errors.New("registry: invalid allocation response")
	}
	node.MachineID, node.Generation = uint16(res[0]), uint64(res[1])
	return start, nil
}

func (b *redisBackend) renew(ctx context.Context, n Node) error {
	return b.owned(ctx, n, "renew", b.ttl)
}

func (b *redisBackend) release(ctx context.Context, n Node) error {
	if n.Generation == 0 {
		return nil
	}
	return b.owned(ctx, n, "release", "")
}

func (b *redisBackend) close() error { return b.client.Close() }

func (b *redisBackend) publish(ctx context.Context, n Node) error {
	if len(n.Services) == 0 {
		return b.owned(ctx, n, "withdraw", "")
	}
	data, err := json.Marshal(n)
	if err != nil {
		return err
	}
	return b.owned(ctx, n, "publish", data)
}

func (b *redisBackend) owned(ctx context.Context, n Node, op string, value any) error {
	token := fmt.Sprintf("%s:%d", n.InstanceID, n.Generation)
	ok, err := ownedScript.Run(ctx, b.client, b.keys, n.MachineID, token, op, value, b.channel).Int()
	if err != nil {
		return fmt.Errorf("registry: %s: %w", op, err)
	}
	if ok != 1 {
		return ErrLost
	}
	return nil
}

// 订阅确认后加载全量。只把通知当成失效信号，断线重订时立即校准。
func (b *redisBackend) follow(ctx context.Context, d *directory) error {
	sub := b.client.Subscribe(ctx, b.channel)
	defer sub.Close()
	reply, err := sub.ReceiveTimeout(ctx, 3*time.Second)
	if err != nil {
		return err
	}
	if _, ok := reply.(*redis.Subscription); !ok {
		return errors.New("registry: missing Redis subscription acknowledgement")
	}
	events := sub.ChannelWithSubscriptions()
	if err := b.refresh(ctx, d); err != nil {
		return err
	}
	poll := time.NewTimer(jitter(b.period))
	defer poll.Stop()
	var pending <-chan time.Time
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case msg, ok := <-events:
			if !ok {
				return errors.New("registry: Redis subscription closed")
			}
			if _, reconnected := msg.(*redis.Subscription); !reconnected {
				if pending == nil {
					pending = time.After(min(100*time.Millisecond, b.period))
				}
				continue
			}
		case <-pending:
		case <-poll.C:
			poll.Reset(jitter(b.period))
		}
		pending = nil
		if err := b.refresh(ctx, d); err != nil {
			return err
		}
	}
}

func (b *redisBackend) refresh(ctx context.Context, d *directory) error {
	start := time.Now()
	raw, err := discoverScript.Run(ctx, b.client, b.keys, b.margin.Milliseconds()).StringSlice()
	if err != nil {
		return fmt.Errorf("registry: discover: %w", err)
	}
	if len(raw)%2 != 0 {
		return errors.New("registry: missing Redis expiry")
	}
	entries := make([]entry, 0, len(raw)/2)
	for i := 0; i < len(raw); i += 2 {
		var n Node
		if err := json.Unmarshal([]byte(raw[i]), &n); err != nil {
			return err
		}
		ttl, err := strconv.ParseInt(raw[i+1], 10, 64)
		if err != nil {
			return err
		}
		entries = append(entries, entry{node: n, expires: start.Add(time.Duration(ttl) * time.Millisecond)})
	}
	d.apply(entries, true)
	return nil
}
