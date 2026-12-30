package gateway

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gorilla/websocket"
	"github.com/mimis-s/mote/framework/app"
	"github.com/mimis-s/mote/framework/registry"
	"github.com/redis/go-redis/v9"
)

// 同一账号每次登录都有独立令牌，旧连接退出时不能删除新归属。
type binding struct {
	id       int64           // 登录后绑定的玩家编号。
	account  string          // 本次登录的规范化账号。
	token    string          // 完整的网关身份、连接编号与登录代次。
	replaced atomic.Bool     // 标记顶号，后续帧只参与关闭握手。
	once     sync.Once       // 只发一次关闭帧。
	conn     *websocket.Conn // 只用于向被替换的连接发送关闭帧。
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
	reg    *registry.Registry    // 读取网关身份并校验节点租约。
	local  sync.Map              // 单点按玩家编号持有当前连接。
	tokens sync.Map              // 集群只按令牌查找本机旧连接。
	db     redis.UniversalClient // 集群共享在线归属。
	prefix string                // 按注册域隔离不同环境。
	sub    *redis.PubSub         // 跨网关顶号通知。
	done   chan struct{}         // 等待订阅循环退出。
}

func (o *online) Constructor(mode app.Mode, cfg registry.Config, reg *registry.Registry) error {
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

func (o *online) Close() error {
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

// 在线键寿命长于两分钟的连接空闲上限。校验和续期必须是一个原子操作。
var claim = redis.NewScript(`
local old = redis.call("GET",KEYS[1])
redis.call("SET",KEYS[1],ARGV[1],"EX",180)
if old and old ~= ARGV[1] then redis.call("PUBLISH",ARGV[2],old) end
return 1`)
var renew = redis.NewScript(`
if redis.call("GET",KEYS[1]) == ARGV[1] then return redis.call("EXPIRE",KEYS[1],180) end
return 0`)
var release = redis.NewScript(`
if redis.call("GET",KEYS[1]) == ARGV[1] then return redis.call("DEL",KEYS[1]) end
return 0`)

func (o *online) key(b *binding) []string { return []string{o.prefix + strconv.FormatInt(b.id, 10)} }

func (o *online) login(ctx context.Context, b *binding, connection, epoch int64) error {
	if o.db == nil {
		if old, ok := o.local.Swap(b.id, b); ok {
			old.(*binding).kick()
		}
		return nil
	}
	self, err := o.reg.Self()
	if err != nil {
		return err
	}
	raw, err := json.Marshal(owner{Machine: self.MachineID, Instance: self.InstanceID, Generation: self.Generation, Connection: connection, Epoch: epoch})
	if err != nil {
		return err
	}
	b.token = string(raw)
	o.tokens.Store(b.token, b)
	if err := claim.Run(ctx, o.db, o.key(b), b.token, o.prefix+"kick").Err(); err != nil {
		o.tokens.Delete(b.token)
		return err
	}
	return nil
}

// 通知只负责尽快让旧客户端回到登录页。丢失通知时仍要拒绝旧连接的下一条请求。
func (o *online) current(ctx context.Context, b *binding) (bool, error) {
	if o.db == nil {
		v, _ := o.local.Load(b.id)
		return v == b, nil
	}
	return renew.Run(ctx, o.db, o.key(b), b.token).Bool()
}

func (o *online) logout(ctx context.Context, b *binding) error {
	if o.db == nil {
		o.local.CompareAndDelete(b.id, b)
		return nil
	}
	// 主动登出失败时，连接仍可能有效。保留本机索引，下一次请求重新校验归属。
	// 断线清理失败则由连接退出路径移除本机索引，Redis 记录等待过期。
	if err := release.Run(ctx, o.db, o.key(b), b.token).Err(); err != nil {
		return err
	}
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
