package registry

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"os"
	"strconv"
	"strings"
	"time"

	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.uber.org/zap"
)

type etcdBackend struct {
	revision int64            // 仅目录同步协程推进，表示最后完整应用的版本。
	client   *clientv3.Client // 当前进程的 etcd 客户端。
	prefix   string           // 注册域根路径，末尾含分隔符。
	lease    clientv3.LeaseID // 本实例唯一的租约，编号和服务记录共享。
	ttl      int64            // 本地授权要求的最短租期，单位为秒。
}

func connectEtcd(c Config) (*etcdBackend, error) {
	e := c.Etcd
	opts := clientv3.Config{Endpoints: e.Endpoints, Username: e.Username, Password: e.Password,
		DialTimeout: min(5*time.Second, c.LeaseTTL), Logger: zap.NewNop()}
	if strings.HasPrefix(e.Endpoints[0], "https://") {
		t := &tls.Config{MinVersion: tls.VersionTLS12}
		if e.CAFile != "" {
			pem, err := os.ReadFile(e.CAFile)
			if err != nil {
				return nil, err
			}
			t.RootCAs = x509.NewCertPool()
			if !t.RootCAs.AppendCertsFromPEM(pem) {
				return nil, errors.New("registry: invalid etcd CA")
			}
		}
		if e.CertFile != "" {
			cert, err := tls.LoadX509KeyPair(e.CertFile, e.KeyFile)
			if err != nil {
				return nil, err
			}
			t.Certificates = []tls.Certificate{cert}
		}
		opts.TLS = t
	}
	cli, err := clientv3.New(opts)
	if err != nil {
		return nil, err
	}
	return &etcdBackend{client: cli, prefix: "/mote/" + c.Namespace + "/", ttl: int64(c.LeaseTTL / time.Second)}, nil
}

func (b *etcdBackend) machine(id uint16) string {
	return b.prefix + "machines/" + strconv.Itoa(int(id))
}

func (b *etcdBackend) node(id uint16) string { return b.prefix + "nodes/" + strconv.Itoa(int(id)) }

// 网络分区时给没有传入截止时间的调用方设置上限，避免一直阻塞发布和停服。
func (b *etcdBackend) request(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(ctx, min(5*time.Second, time.Duration(b.ttl)*time.Second))
}

func (b *etcdBackend) acquire(ctx context.Context, c Config, n *Node) (time.Time, error) {
	ctx, cancel := b.request(ctx)
	defer cancel()
	// 只取键名以跳过已占编号。并发抢占仍以事务结果为准。
	keys, err := b.client.Get(ctx, b.prefix+"machines/", clientv3.WithPrefix(), clientv3.WithKeysOnly())
	if err != nil {
		return time.Time{}, err
	}
	used := make(map[string]bool, len(keys.Kvs))
	for _, kv := range keys.Kvs {
		used[string(kv.Key)] = true
	}
	start := time.Now()
	grant, err := b.client.Grant(ctx, b.ttl)
	if err != nil {
		return start, err
	}
	b.lease = grant.ID
	if grant.TTL < b.ttl {
		return start, ErrLost
	}
	for _, id := range candidates(c) {
		key := b.machine(id)
		if used[key] {
			continue
		}
		res, err := b.client.Txn(ctx).If(clientv3.Compare(clientv3.CreateRevision(key), "=", 0)).
			Then(clientv3.OpPut(key, n.InstanceID, clientv3.WithLease(b.lease)), clientv3.OpDelete(b.node(id))).Commit()
		if err != nil {
			return start, err
		}
		if res.Succeeded {
			n.MachineID, n.Generation = id, uint64(res.Header.Revision)
			return start, nil
		}
	}
	return start, ErrExhausted
}

// 创建修订号只在重新分配时变化。校验所有者与租约，阻止旧实例覆盖新记录。
func (b *etcdBackend) owned(ctx context.Context, n Node, ops ...clientv3.Op) error {
	key := b.machine(n.MachineID)
	res, err := b.client.Txn(ctx).If(
		clientv3.Compare(clientv3.CreateRevision(key), "=", int64(n.Generation)),
		clientv3.Compare(clientv3.Value(key), "=", n.InstanceID),
		clientv3.Compare(clientv3.LeaseValue(key), "=", int64(b.lease)),
	).Then(ops...).Commit()
	if err != nil {
		return etcdError(err)
	}
	if !res.Succeeded {
		return ErrLost
	}
	return nil
}

func etcdError(err error) error {
	if errors.Is(err, rpctypes.ErrLeaseNotFound) {
		return ErrLost
	}
	return err
}

func (b *etcdBackend) renew(ctx context.Context, n Node) error {
	res, err := b.client.KeepAliveOnce(ctx, b.lease)
	if err != nil {
		return etcdError(err)
	}
	if res.TTL < b.ttl || res.ID != b.lease {
		return ErrLost
	}
	// 单独删除机器键并不会撤销租约，续租确认后还要检查编号归属。
	return b.owned(ctx, n, clientv3.OpGet(b.machine(n.MachineID)))
}

func (b *etcdBackend) publish(ctx context.Context, n Node) error {
	ctx, cancel := b.request(ctx)
	defer cancel()
	key := b.node(n.MachineID)
	if len(n.Services) == 0 {
		return b.owned(ctx, n, clientv3.OpDelete(key))
	}
	data, err := json.Marshal(n)
	if err != nil {
		return err
	}
	return b.owned(ctx, n, clientv3.OpPut(key, string(data), clientv3.WithLease(b.lease)))
}

func (b *etcdBackend) decode(key, value []byte, deleted bool) (entry, error) {
	if deleted {
		id, err := strconv.ParseUint(strings.TrimPrefix(string(key), b.prefix+"nodes/"), 10, 16)
		if err != nil || id == 0 || string(key) != b.node(uint16(id)) {
			return entry{}, errors.New("registry: invalid etcd key")
		}
		return entry{node: Node{MachineID: uint16(id)}}, nil
	}
	var n Node
	if err := json.Unmarshal(value, &n); err != nil {
		return entry{}, err
	}
	if n.MachineID == 0 || string(key) != b.node(n.MachineID) {
		return entry{}, errors.New("registry: invalid etcd node")
	}
	return entry{node: n}, nil
}

func (b *etcdBackend) follow(ctx context.Context, d *directory) error {
	prefix := b.prefix + "nodes/"
	if b.revision == 0 || d.needsReload() {
		read, cancel := b.request(ctx)
		res, err := b.client.Get(read, prefix, clientv3.WithPrefix())
		cancel()
		if err != nil {
			return err
		}
		entries := make([]entry, 0, len(res.Kvs))
		for _, kv := range res.Kvs {
			if kv.Lease == 0 {
				return errors.New("registry: etcd node without lease")
			}
			e, err := b.decode(kv.Key, kv.Value, false)
			if err != nil {
				return err
			}
			entries = append(entries, e)
		}
		d.apply(entries, true)
		b.revision = res.Header.Revision
	}
	run, cancel := context.WithCancel(clientv3.WithRequireLeader(ctx))
	defer cancel()
	events := b.client.Watch(run, prefix, clientv3.WithPrefix(), clientv3.WithRev(b.revision+1), clientv3.WithProgressNotify())
	// 正常续租不会修改 nodes 目录。主动获取进度，避免把安静的目录判定为失效。
	timer := time.NewTicker(5 * time.Second)
	defer timer.Stop()
	for {
		select {
		case <-run.Done():
			return run.Err()
		case <-timer.C:
			if time.Since(d.view.Load().confirmed) > 12*time.Second {
				b.revision = 0
				return errNoProgress
			}
			probe, done := context.WithTimeout(run, 2*time.Second)
			err := b.client.RequestProgress(probe)
			done()
			if err != nil {
				return err
			}
		case response, ok := <-events:
			if !ok {
				return errors.New("registry: etcd watch ended")
			}
			if err := response.Err(); err != nil {
				if response.CompactRevision != 0 || errors.Is(err, rpctypes.ErrCompacted) {
					b.revision = 0
				}
				return err
			}
			if d.needsReload() {
				b.revision = 0
				return errNoProgress
			}
			if response.IsProgressNotify() {
				if response.Header.Revision >= b.revision {
					b.revision = response.Header.Revision
					d.apply(nil, false)
				}
				continue
			}
			// 完整解析后一次发布。普通事件的响应头可能领先于已交付的事件，不能直接当作游标。
			batch := make([]entry, 0, len(response.Events))
			revision := b.revision
			for _, ev := range response.Events {
				if ev.Kv.ModRevision <= b.revision {
					continue
				}
				if ev.Type != clientv3.EventTypeDelete && ev.Kv.Lease == 0 {
					b.revision = 0
					return errors.New("registry: etcd node without lease")
				}
				e, err := b.decode(ev.Kv.Key, ev.Kv.Value, ev.Type == clientv3.EventTypeDelete)
				if err != nil {
					b.revision = 0
					return err
				}
				batch = append(batch, e)
				revision = ev.Kv.ModRevision
			}
			if len(batch) > 0 {
				d.apply(batch, false)
				b.revision = revision
			}
		}
	}
}

// 只撤销本进程申请的租约。即使编号已被接管也不会按编号删除别人的记录。
func (b *etcdBackend) release(ctx context.Context, _ Node) error {
	if b.lease == 0 {
		return nil
	}
	ctx, cancel := b.request(ctx)
	defer cancel()
	_, err := b.client.Revoke(ctx, b.lease)
	return etcdError(err)
}

func (b *etcdBackend) close() error { return b.client.Close() }
