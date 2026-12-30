package gateway

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gorilla/websocket"
	"github.com/mimis-s/mote/framework/app"
	"github.com/mimis-s/mote/framework/registry"
	"github.com/mimis-s/mote/server/internal/contest"
	"github.com/redis/go-redis/v9"
)

var (
	errSessionReplaced = errors.New("gateway: 会话已被替换")
	errSessionExpired  = errors.New("gateway: 会话已失效")
)

// 连接令牌每次换线都变化，会话代次只在主动登录时更新。
type binding struct {
	id       int64           // 登录后绑定的玩家编号。
	account  string          // 本次登录的规范化账号。
	token    string          // 完整的网关身份、连接编号与本次请求编号。
	epoch    string          // 仅用于验证同一登录会话的自动重连。
	replaced atomic.Bool     // 标记顶号，后续帧只参与关闭握手。
	once     sync.Once       // 只发一次关闭帧。
	conn     *websocket.Conn // 用于顶号时发送关闭帧。
	ready    chan string     // 最新匹配成功提示，比赛详情由外围查询获取。
	wake     chan struct{}   // 容量为一，只提示收件箱有变化，不在内存堆积消息。
}

func (b *binding) notify() {
	select {
	case b.wake <- struct{}{}:
	default:
	}
}

func (b *binding) kick() {
	b.once.Do(func() {
		b.replaced.Store(true)
		if err := b.conn.WriteControl(websocket.CloseMessage, websocket.FormatCloseMessage(4001, "SESSION_REPLACED"), time.Now().Add(time.Second)); err != nil {
			_ = b.conn.Close()
			return
		}
		// 读协程等待客户端回送关闭帧。超时才强制断开，避免未读上行触发 TCP 重置。
		time.AfterFunc(time.Second, func() { _ = b.conn.Close() })
	})
}

// 在线键只记录身份，转发地址每次从注册中心取得。
type owner struct {
	Machine    uint16 // 网关机器编号。
	Instance   string // 进程实例标识。
	Generation uint64 // 机器租约代次。
	Connection int64  // WebSocket 连接编号。
	Epoch      int64  // 本次登录的唯一请求编号。
}

type online struct {
	store     *contest.Store        // 比赛通知来源。
	matches   *redis.PubSub         // 本机所有连接共用一个订阅。
	matchDone chan struct{}         // 退出前等待比赛通知结束。
	reg       *registry.Registry    // 读取网关身份并校验节点租约。
	local     sync.Map              // 本机在线连接，单点还保留短期离线代次。
	tokens    sync.Map              // 集群只按令牌查找本机旧连接。
	db        redis.UniversalClient // 集群共享在线归属。
	prefix    string                // 按注册域隔离不同环境。
	sub       *redis.PubSub         // 跨网关顶号通知。
	done      chan struct{}         // 等待订阅循环退出。
}

func (o *online) Constructor(mode app.Mode, cfg registry.Config, reg *registry.Registry, store *contest.Store) error {
	o.store = store
	if mode == app.Standalone {
		return nil
	}
	o.reg = reg
	r := cfg.Redis
	if len(r.Addrs) == 0 {
		return errors.New("gateway: 集群登录需要 registry.redis.addrs")
	}
	ns := cfg.Namespace
	if ns == "" {
		ns = "mote"
	}
	o.prefix = ns + ":online:"
	o.db = redis.NewUniversalClient(&redis.UniversalOptions{Addrs: r.Addrs, Username: r.Username, Password: r.Password, DB: r.DB, ContextTimeoutEnabled: true})
	return nil
}

var _ app.Component = (*online)(nil)

func (o *online) Init(context.Context) error { return nil }
func (o *online) Stop(context.Context) error { return o.Close() }

func (o *online) Start(ctx context.Context) error {
	if o.store.Enabled() {
		sub, err := o.store.Subscribe(ctx, "ready")
		if err != nil {
			return err
		}
		o.matches = sub
		o.matchDone = make(chan struct{})
		go o.pushMatches()
	}
	if o.db == nil {
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	o.sub = o.db.Subscribe(ctx, o.prefix+"kick")
	if _, err := o.sub.Receive(ctx); err != nil {
		return err
	}
	o.done = make(chan struct{})
	go func() {
		defer close(o.done)
		for msg := range o.sub.Channel() {
			if v, ok := o.tokens.Load(msg.Payload); ok {
				v.(*binding).kick()
			}
		}
	}()
	return nil
}

func (o *online) pushMatches() {
	defer close(o.matchDone)
	for msg := range o.matches.Channel() {
		var m contest.Meta
		if json.Unmarshal([]byte(msg.Payload), &m) != nil {
			continue
		}
		mid := strconv.FormatInt(m.ID, 10)
		for _, id := range m.Players {
			value, _ := o.local.Load(id)
			if b, ok := value.(*binding); ok && !b.replaced.Load() {
				select {
				case b.ready <- mid:
				default:
				}
			}
		}
	}
}

func (o *online) Close() error {
	if o.matches != nil {
		_ = o.matches.Close()
		<-o.matchDone
	}
	if o.db == nil {
		return nil
	}
	if o.sub != nil {
		_ = o.sub.Close()
	}
	if o.done != nil {
		<-o.done
	}
	return o.db.Close()
}

// 归属与代次分开存储，离线保留代次不会阻止 MQ 离线认领。
// 在写入和发布顶号通知前原子校验，旧代次绝不能改变新连接的归属。
var claim = redis.NewScript(`
if ARGV[4] == "resume" then
 local epoch = redis.call("GET",KEYS[2])
 if not epoch then return -1 end
 if epoch ~= ARGV[3] then return 0 end
end
local old = redis.call("GET",KEYS[1])
redis.call("SET",KEYS[1],ARGV[1],"EX",180)
redis.call("SET",KEYS[2],ARGV[3],"EX",300)
if old and old ~= ARGV[1] then redis.call("PUBLISH",ARGV[2],old) end
return 1`)
var renew = redis.NewScript(`
if redis.call("GET",KEYS[1]) ~= ARGV[1] then return 0 end
redis.call("EXPIRE",KEYS[2],300)
return redis.call("EXPIRE",KEYS[1],180)`)
var unbind = redis.NewScript(`
if redis.call("GET",KEYS[1]) ~= ARGV[1] then return 0 end
if ARGV[2] == "logout" then redis.call("DEL",KEYS[2])
else redis.call("EXPIRE",KEYS[2],180) end
return redis.call("DEL",KEYS[1])`)
var release = redis.NewScript(`
if redis.call("GET",KEYS[1]) == ARGV[1] then return redis.call("DEL",KEYS[1]) end
return 0`)

func (o *online) keys(b *binding) []string {
	key := o.prefix + strconv.FormatInt(b.id, 10)
	// 保留原在线键，代次键用相同的 Redis Cluster 哈希槽。
	return []string{key, "{" + key + "}:epoch"}
}

func (o *online) login(ctx context.Context, b *binding, connection, requestID int64, expected *string) error {
	mode := "login"
	if expected != nil {
		if *expected == "" {
			return errSessionExpired
		}
		b.epoch = *expected
		mode = "resume"
	} else {
		var nonce [16]byte
		if _, err := rand.Read(nonce[:]); err != nil {
			return err
		}
		b.epoch = hex.EncodeToString(nonce[:])
	}
	if o.db == nil {
		return o.claimLocal(b, expected != nil)
	}
	self, err := o.reg.Self()
	if err != nil {
		return err
	}
	raw, err := json.Marshal(owner{Machine: self.MachineID, Instance: self.InstanceID, Generation: self.Generation, Connection: connection, Epoch: requestID})
	if err != nil {
		return err
	}
	b.token = string(raw)
	o.tokens.Store(b.token, b)
	result, err := claim.Run(ctx, o.db, o.keys(b), b.token, o.prefix+"kick", b.epoch, mode).Int()
	if err != nil || result != 1 {
		o.tokens.Delete(b.token)
		if err != nil {
			return err
		}
		if result == 0 {
			return errSessionReplaced
		}
		return errSessionExpired
	}
	o.local.Store(b.id, b)
	return nil
}

// 单点断线时只保留代次，不保留连接和玩家邮箱。
type detached struct {
	epoch string    // 最后一次主动登录签发的代次。
	until time.Time // 重连截止时间。
}

func (o *online) claimLocal(b *binding, resume bool) error {
	for {
		old, ok := o.local.Load(b.id)
		if !ok {
			if resume {
				return errSessionExpired
			}
			if _, loaded := o.local.LoadOrStore(b.id, b); loaded {
				continue
			}
			return nil
		}
		if resume {
			switch prev := old.(type) {
			case *binding:
				if prev.epoch != b.epoch {
					return errSessionReplaced
				}
			case *detached:
				if !time.Now().Before(prev.until) {
					return errSessionExpired
				}
				if prev.epoch != b.epoch {
					return errSessionReplaced
				}
			}
		}
		if !o.local.CompareAndSwap(b.id, old, b) {
			continue
		}
		if prev, online := old.(*binding); online {
			prev.kick()
		}
		return nil
	}
}

// 通知只负责尽快让旧客户端回到登录页。丢失通知时仍要拒绝旧连接的下一条请求。
func (o *online) current(ctx context.Context, b *binding) (bool, error) {
	if o.db == nil {
		v, _ := o.local.Load(b.id)
		return v == b, nil
	}
	return renew.Run(ctx, o.db, o.keys(b), b.token).Bool()
}

func (o *online) disconnect(ctx context.Context, b *binding) error {
	if o.db == nil {
		id := b.id
		const ttl = 3 * time.Minute
		d := &detached{epoch: b.epoch, until: time.Now().Add(ttl)}
		if o.local.CompareAndSwap(id, b, d) {
			time.AfterFunc(ttl, func() { o.local.CompareAndDelete(id, d) })
		}
		return nil
	}
	o.local.CompareAndDelete(b.id, b)
	o.tokens.Delete(b.token)
	return unbind.Run(ctx, o.db, o.keys(b), b.token, "disconnect").Err()
}

func (o *online) logout(ctx context.Context, b *binding) error {
	if o.db == nil {
		o.local.CompareAndDelete(b.id, b)
		return nil
	}
	// 主动登出失败时，连接仍可能有效。保留本机索引，下一次请求重新校验归属。
	// 断线清理失败则由连接退出路径移除本机索引，Redis 记录等待过期。
	if err := unbind.Run(ctx, o.db, o.keys(b), b.token, "logout").Err(); err != nil {
		return err
	}
	o.local.CompareAndDelete(b.id, b)
	o.tokens.Delete(b.token)
	return nil
}

// 玩家邮箱负责本机串行。跨网关交接和离线处理共享短租约，业务截止时间早于租约到期。
// 不复用事件编号作为锁令牌，防止重投时旧执行者误释放新锁。
func (o *online) exclusive(ctx context.Context, id int64, fn func() error) (err error) {
	if o.db == nil {
		return fn()
	}
	key := o.prefix + "lock:" + strconv.FormatInt(id, 10)
	var nonce [16]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		return err
	}
	token := string(nonce[:])
	for {
		ok, err := o.db.SetNX(ctx, key, token, 15*time.Second).Result()
		if err != nil {
			return err
		}
		if ok {
			break
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(10 * time.Millisecond):
		}
	}
	defer func() {
		cleanup, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		released, e := release.Run(cleanup, o.db, []string{key}, token).Bool()
		if err == nil && (e != nil || !released) {
			err = errors.Join(errors.New("gateway: 玩家锁失效"), e)
		}
	}()
	if err := ctx.Err(); err != nil {
		return err
	}
	return fn()
}

func (o *online) forget(b *binding) {
	o.local.CompareAndDelete(b.id, b)
	o.tokens.Delete(b.token)
}
