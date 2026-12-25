package registry

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"os"
	"strconv"
	"strings"
	"time"

	coordination "k8s.io/api/coordination/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/watch"
	typed "k8s.io/client-go/kubernetes/typed/coordination/v1"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	"k8s.io/client-go/util/flowcontrol"
	"k8s.io/client-go/util/retry"
)

const (
	registryLabel  = "mote.io/registry"
	nodeAnnotation = "mote.io/node"
)

type kubernetesBackend struct {
	discover typed.LeaseInterface // 与身份管理分开限流的目录客户端。
	version  string               // 最近完整应用的列表或事件版本，仅同步协程使用。
	leases   typed.LeaseInterface // 仅访问指定命名空间的 coordination.k8s.io/v1 Lease。
	domain   string               // 业务注册域，同一命名空间内可区分不同目录。
	duration int32                // 向其他进程声明的最短占用秒数，覆盖本地安全授权期。
}

func connectKubernetes(c Config) (*kubernetesBackend, error) {
	k := c.Kubernetes
	var cfg *rest.Config
	var err error
	if k.Kubeconfig != "" {
		loader := clientcmd.NewNonInteractiveDeferredLoadingClientConfig(
			&clientcmd.ClientConfigLoadingRules{ExplicitPath: k.Kubeconfig}, &clientcmd.ConfigOverrides{})
		cfg, err = loader.ClientConfig()
		if err == nil && k.Namespace == "" {
			k.Namespace, _, err = loader.Namespace()
		}
	} else {
		cfg, err = rest.InClusterConfig()
		if err == nil && k.Namespace == "" {
			var data []byte
			data, err = os.ReadFile("/var/run/secrets/kubernetes.io/serviceaccount/namespace")
			k.Namespace = strings.TrimSpace(string(data))
		}
	}
	if err != nil {
		return nil, err
	}
	if k.Namespace == "" {
		return nil, errors.New("registry: missing Kubernetes namespace")
	}
	identity, discovery := kubeClients(cfg, c.LeaseTTL)
	cli, err := typed.NewForConfig(identity)
	if err != nil {
		return nil, err
	}
	reader, err := typed.NewForConfig(discovery)
	if err != nil {
		return nil, err
	}
	seconds := (c.LeaseTTL - c.SafetyMargin + time.Second - 1) / time.Second
	return &kubernetesBackend{discover: reader.Leases(k.Namespace), leases: cli.Leases(k.Namespace), domain: c.Namespace, duration: int32(seconds)}, nil
}

func (b *kubernetesBackend) name(id uint16) string {
	return "mote-" + b.domain + "-" + strconv.Itoa(int(id))
}

func (b *kubernetesBackend) records(ctx context.Context) (*coordination.LeaseList, error) {
	return b.leases.List(ctx, metav1.ListOptions{LabelSelector: registryLabel + "=" + b.domain})
}

func held(l *coordination.Lease) bool {
	return l.Spec.HolderIdentity != nil && *l.Spec.HolderIdentity != ""
}

func expires(l *coordination.Lease) time.Time {
	if l.Spec.RenewTime == nil || l.Spec.LeaseDurationSeconds == nil || *l.Spec.LeaseDurationSeconds <= 0 {
		return time.Time{}
	}
	return l.Spec.RenewTime.Add(time.Duration(*l.Spec.LeaseDurationSeconds) * time.Second)
}

func (b *kubernetesBackend) acquire(ctx context.Context, c Config, n *Node) (time.Time, error) {
	records, err := b.records(ctx)
	if err != nil {
		return time.Time{}, err
	}
	byName := make(map[string]*coordination.Lease, len(records.Items))
	for i := range records.Items {
		l := &records.Items[i]
		byName[l.Name] = l
	}
	observed := time.Now()
	var stale []uint16
	for _, id := range candidates(c) {
		old := byName[b.name(id)]
		if old != nil && held(old) {
			if until := expires(old); !until.IsZero() && !until.After(observed) {
				stale = append(stale, id)
			}
			continue
		}
		start, err := b.claim(ctx, id, old, n)
		if !apierrors.IsAlreadyExists(err) && !apierrors.IsConflict(err) {
			return start, err
		}
	}
	// Kubernetes 不自动删除过期 Lease。墙上时间只筛选候选项，不授权接管。
	// 从本机观察起再等完整占用期，最后用原 resourceVersion 条件更新。
	for _, id := range stale {
		old := byName[b.name(id)]
		wait := time.Until(observed.Add(time.Duration(*old.Spec.LeaseDurationSeconds) * time.Second))
		if wait > 0 {
			timer := time.NewTimer(wait)
			select {
			case <-ctx.Done():
				timer.Stop()
				return time.Time{}, ctx.Err()
			case <-timer.C:
			}
		}
		start, err := b.claim(ctx, id, old, n)
		if !apierrors.IsConflict(err) && !apierrors.IsNotFound(err) {
			return start, err
		}
	}
	return time.Time{}, ErrExhausted
}

func (b *kubernetesBackend) claim(ctx context.Context, id uint16, old *coordination.Lease, n *Node) (time.Time, error) {
	l := &coordination.Lease{ObjectMeta: metav1.ObjectMeta{Name: b.name(id), Labels: map[string]string{registryLabel: b.domain}}}
	gen := int32(1)
	if old != nil {
		if old.ResourceVersion == "" || old.Spec.LeaseTransitions == nil || *old.Spec.LeaseTransitions < 1 || *old.Spec.LeaseTransitions == math.MaxInt32 {
			return time.Time{}, errors.New("registry: invalid Kubernetes lease generation")
		}
		l = old.DeepCopy()
		gen = *old.Spec.LeaseTransitions + 1
		delete(l.Annotations, nodeAnnotation)
	}
	start := time.Now()
	stamp := metav1.NewMicroTime(start.UTC())
	l.Spec = coordination.LeaseSpec{HolderIdentity: &n.InstanceID, LeaseTransitions: &gen, LeaseDurationSeconds: &b.duration, AcquireTime: &stamp, RenewTime: &stamp}
	var err error
	if old == nil {
		_, err = b.leases.Create(ctx, l, metav1.CreateOptions{})
	} else {
		_, err = b.leases.Update(ctx, l, metav1.UpdateOptions{})
	}
	if err == nil {
		n.MachineID, n.Generation = id, uint64(gen)
	}
	return start, err
}

// 续租、发布共用一个对象。遇到冲突重读并重新校验归属，只改本次操作负责的字段。
func (b *kubernetesBackend) update(ctx context.Context, n Node, change func(*coordination.Lease)) error {
	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		l, err := b.leases.Get(ctx, b.name(n.MachineID), metav1.GetOptions{})
		if err != nil {
			return err
		}
		if !held(l) || *l.Spec.HolderIdentity != n.InstanceID || l.Spec.LeaseTransitions == nil || uint64(*l.Spec.LeaseTransitions) != n.Generation ||
			l.Labels[registryLabel] != b.domain || l.Spec.LeaseDurationSeconds == nil || *l.Spec.LeaseDurationSeconds != b.duration || l.ResourceVersion == "" {
			return ErrLost
		}
		change(l)
		_, err = b.leases.Update(ctx, l, metav1.UpdateOptions{})
		return err
	})
	if apierrors.IsNotFound(err) {
		return ErrLost
	}
	return err
}

func (b *kubernetesBackend) renew(ctx context.Context, n Node) error {
	return b.update(ctx, n, func(l *coordination.Lease) {
		stamp := metav1.NewMicroTime(time.Now().UTC())
		l.Spec.RenewTime = &stamp
	})
}

func (b *kubernetesBackend) publish(ctx context.Context, n Node) error {
	data, err := json.Marshal(n)
	if err != nil {
		return err
	}
	return b.update(ctx, n, func(l *coordination.Lease) {
		if len(n.Services) == 0 {
			delete(l.Annotations, nodeAnnotation)
			return
		}
		if l.Annotations == nil {
			l.Annotations = make(map[string]string)
		}
		l.Annotations[nodeAnnotation] = string(data)
	})
}

func (b *kubernetesBackend) release(ctx context.Context, n Node) error {
	if n.Generation == 0 {
		return nil
	}
	return b.update(ctx, n, func(l *coordination.Lease) {
		l.Spec.HolderIdentity = nil
		delete(l.Annotations, nodeAnnotation)
	})
}

// CopyConfig 会复用已有的限流器，必须为两种用途分别创建。
func kubeClients(base *rest.Config, ttl time.Duration) (*rest.Config, *rest.Config) {
	identity, discovery := rest.CopyConfig(base), rest.CopyConfig(base)
	identity.RateLimiter = flowcontrol.NewTokenBucketRateLimiter(5, 10)
	identity.Timeout = min(5*time.Second, ttl)
	identity.UserAgent = "mote-registry-identity"
	discovery.RateLimiter = flowcontrol.NewTokenBucketRateLimiter(2, 5)
	discovery.Timeout = 0
	// Lease 心跳会广播到所有观察者。优先使用紧凑的原生编码，兼容仅提供 JSON 的服务。
	discovery.AcceptContentTypes = "application/vnd.kubernetes.protobuf,application/json"
	discovery.UserAgent = "mote-registry-discovery"
	return identity, discovery
}

func (b *kubernetesBackend) decode(l *coordination.Lease, deleted bool) (entry, error) {
	prefix := "mote-" + b.domain + "-"
	id, err := strconv.ParseUint(strings.TrimPrefix(l.Name, prefix), 10, 16)
	if err != nil || id == 0 || b.name(uint16(id)) != l.Name {
		return entry{}, errors.New("registry: invalid Kubernetes lease name")
	}
	raw := l.Annotations[nodeAnnotation]
	if deleted || raw == "" || !held(l) || !time.Now().Before(expires(l)) {
		return entry{node: Node{MachineID: uint16(id)}}, nil
	}
	var n Node
	if err := json.Unmarshal([]byte(raw), &n); err != nil {
		return entry{}, err
	}
	if n.MachineID != uint16(id) || n.InstanceID != *l.Spec.HolderIdentity || l.Spec.LeaseTransitions == nil || n.Generation != uint64(*l.Spec.LeaseTransitions) {
		return entry{}, errors.New("registry: inconsistent Kubernetes node")
	}
	return entry{node: n, expires: expires(l)}, nil
}

func (b *kubernetesBackend) load(ctx context.Context) ([]entry, string, error) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	list, err := b.discover.List(ctx, metav1.ListOptions{LabelSelector: registryLabel + "=" + b.domain})
	if err != nil {
		return nil, "", err
	}
	if list.ResourceVersion == "" {
		return nil, "", errors.New("registry: missing Kubernetes resourceVersion")
	}
	entries := make([]entry, 0, len(list.Items))
	for i := range list.Items {
		e, err := b.decode(&list.Items[i], false)
		if err != nil {
			return nil, "", err
		}
		if len(e.node.Services) != 0 {
			entries = append(entries, e)
		}
	}
	return entries, list.ResourceVersion, nil
}

func (b *kubernetesBackend) follow(ctx context.Context, d *directory) (err error) {
	defer func() {
		if apierrors.IsGone(err) || apierrors.IsResourceExpired(err) {
			b.version = ""
		}
	}()
	if d.needsReload() {
		b.version = ""
	}
	rv := b.version
	var initial []entry
	if rv == "" {
		initial, rv, err = b.load(ctx)
		if err != nil {
			return err
		}
	}
	// Watch 没有固定的 HTTP 超时。长时间无进度时重建列表，避免静默断流。
	run, cancel := context.WithCancel(ctx)
	defer cancel()
	handshake := time.AfterFunc(5*time.Second, cancel)
	stream, err := b.discover.Watch(run, metav1.ListOptions{LabelSelector: registryLabel + "=" + b.domain, ResourceVersion: rv, AllowWatchBookmarks: true})
	handshake.Stop()
	if err != nil {
		return err
	}
	defer stream.Stop()
	if b.version == "" {
		d.apply(initial, true)
		b.version = rv
	}
	idle := time.NewTicker(2 * time.Second)
	defer idle.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-idle.C:
			if time.Since(d.view.Load().confirmed) >= 12*time.Second {
				b.version = ""
				return errNoProgress
			}
		case event, ok := <-stream.ResultChan():
			if !ok {
				return errors.New("registry: Kubernetes watch ended")
			}
			if event.Type == watch.Error {
				return apierrors.FromObject(event.Object)
			}
			if d.needsReload() {
				b.version = ""
				return errNoProgress
			}
			l, ok := event.Object.(*coordination.Lease)
			if !ok || l.ResourceVersion == "" {
				b.version = ""
				return errors.New("registry: invalid Lease event")
			}
			switch event.Type {
			case watch.Added, watch.Modified, watch.Deleted:
				e, err := b.decode(l, event.Type == watch.Deleted)
				if err != nil {
					b.version = ""
					return err
				}
				d.apply([]entry{e}, false)
			case watch.Bookmark:
				d.apply(nil, false)
			default:
				b.version = ""
				return errors.New("registry: unexpected watch event")
			}
			b.version = l.ResourceVersion
		}
	}
}

// client-go 复用进程级 HTTP 连接池。
func (b *kubernetesBackend) close() error { return nil }
