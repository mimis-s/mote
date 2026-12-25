package registry

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/mimis-s/mote/framework/app"
	"github.com/mimis-s/mote/framework/di"
	"github.com/mimis-s/mote/framework/uid"
	coordination "k8s.io/api/coordination/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func checkConfigFile(t *testing.T, backend, section string) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "node.yaml")
	namespace := "test"
	if backend == "etcd" {
		namespace = fmt.Sprintf("test-%d", time.Now().UnixNano())
	}
	data := fmt.Sprintf("registry:\n  backend: %s\n  namespace: %s\n  endpoint: player:9000\n  %s\n", backend, namespace, section)
	if err := os.WriteFile(path, []byte(data), 0600); err != nil {
		t.Fatal(err)
	}
	b, err := app.NewBuilderFromArgs([]string{"--mode", "cluster", "--services", "player", "--config", path})
	if err != nil {
		t.Fatal(err)
	}
	var r *Registry
	b.AddService(service("player")).Add(di.Provide(capture{&r}))
	RegisterFromConfig(b)
	a, err := b.Build()
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if err := a.Start(ctx); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := a.Stop(ctx); err != nil {
			t.Error(err)
		}
	}()
	if r.cfg.Backend != backend {
		t.Fatal(r.cfg.Backend)
	}
	id, err := uid.New()
	if err != nil || id.MachineID() != r.Stats().MachineID || id.MachineID() == 0 {
		t.Fatal(id, err)
	}
	assertServices(t, r, "player", 1)
}

func TestBackendSelection(t *testing.T) {
	c := clusterConfig("localhost:6379")
	r, err := newRegistry(app.Cluster, c, nil, nil)
	if err != nil || r.cfg.Backend != "redis" {
		t.Fatal(err)
	}
	c.Backend = "kubernetes"
	c.Redis.Addrs = []string{""}
	if _, err := newRegistry(app.Cluster, c, nil, nil); err != nil {
		t.Fatal(err)
	}
	c.Backend = "etcd"
	c.Etcd.Endpoints = []string{"https://localhost:2379"}
	r, err = newRegistry(app.Cluster, c, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	c.Etcd.Endpoints[0] = ""
	if r.cfg.Etcd.Endpoints[0] == "" {
		t.Fatal("配置快照被外部修改")
	}
	invalid := []Config{
		{Backend: "other"},
		{Backend: "etcd"},
		{Backend: "etcd", Etcd: EtcdConfig{Endpoints: []string{"http://host"}, Username: "user", Password: "secret"}},
		{Backend: "etcd", Etcd: EtcdConfig{Endpoints: []string{"https://host"}, CertFile: "cert"}},
		{Backend: "etcd", Namespace: "a/b", Etcd: EtcdConfig{Endpoints: []string{"https://host"}}},
		{Backend: "kubernetes", LeaseTTL: 1500 * time.Millisecond},
		{Backend: "kubernetes", Kubernetes: KubernetesConfig{Namespace: "bad ns"}},
	}
	for _, bad := range invalid {
		bad.Endpoint = "player:9000"
		if _, err := newRegistry(app.Cluster, bad, nil, nil); err == nil {
			t.Fatal("非法配置", bad.Backend)
		}
	}
}

func checkBackend(t *testing.T, c Config) {
	t.Helper()
	ctx := context.Background()
	first := startNode(t, c)
	firstEndpoint := c.Endpoint
	c.Endpoint = "player-2:9000"
	second := startNode(t, c)
	assertServices(t, second, "", 0)
	if err := first.PublishServices(ctx, []string{"player", "world"}); err != nil {
		t.Fatal(err)
	}
	if err := second.PublishServices(ctx, []string{"player"}); err != nil {
		t.Fatal(err)
	}
	if err := first.renew(ctx, first.lease.Load()); err != nil {
		t.Fatal(err)
	}
	nodes := assertServices(t, second, "player", 2)
	if nodes[0].MachineID != c.MachineID.Min || nodes[1].MachineID != c.MachineID.Max || nodes[0].InstanceID == nodes[1].InstanceID {
		t.Fatal(nodes)
	}
	if got := assertServices(t, second, "world", 1)[0]; got.Endpoint != firstEndpoint {
		t.Fatal(got)
	}
	if err := first.PublishServices(ctx, []string{"player"}); err != nil {
		t.Fatal(err)
	}
	assertServices(t, second, "world", 0)
	if err := first.PublishServices(ctx, nil); err != nil {
		t.Fatal(err)
	}
	assertServices(t, second, "player", 1)
	blocked, err := newRegistry(app.Cluster, c, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer blocked.Stop(ctx)
	if err := blocked.Start(ctx); !errors.Is(err, ErrExhausted) {
		t.Fatal(err)
	}
	if s := blocked.Stats(); s.StartErrors != 1 || s.LeaseValid {
		t.Fatal(s)
	}
	old := first.self
	if err := first.PublishServices(ctx, []string{"player"}); err != nil {
		t.Fatal(err)
	}
	assertServices(t, second, "player", 2)
	if err := first.Stop(ctx); err != nil {
		t.Fatal(err)
	}
	assertServices(t, second, "player", 1)
	next := startNode(t, c)
	if next.self.MachineID != old.MachineID || next.self.Generation <= old.Generation {
		t.Fatal(old, next.self)
	}
	if err := next.PublishServices(ctx, []string{"world"}); err != nil {
		t.Fatal(err)
	}
	if err := next.remote.publish(ctx, old); !errors.Is(err, ErrLost) {
		t.Fatal("旧身份撤下了新服务", err)
	}
	if redis, ok := second.remote.(*redisBackend); ok {
		for _, op := range []string{"renew", "release", "publish"} {
			if err := redis.owned(ctx, old, op, 30000); !errors.Is(err, ErrLost) {
				t.Fatal(op, err)
			}
		}
	}
	assertServices(t, second, "world", 1)
	if err := next.PublishServices(ctx, nil); err != nil {
		t.Fatal(err)
	}
	assertServices(t, second, "world", 0)
	if err := next.renew(ctx, next.lease.Load()); err != nil {
		t.Fatal(err)
	}
}

func TestExternalEtcd(t *testing.T) {
	addr := os.Getenv("MOTE_TEST_ETCD")
	if addr == "" {
		t.Skip("设置 MOTE_TEST_ETCD 以使用独立测试实例")
	}
	// 测试使用独立注册域，避免与其他并行运行的测试共享机器编号。
	t.Run("Config", func(t *testing.T) { checkConfigFile(t, "etcd", fmt.Sprintf("etcd: {endpoints: [%q]}", addr)) })
	c := clusterConfig("")
	c.Backend = "etcd"
	c.Etcd.Endpoints = []string{addr}
	t.Run("Lifecycle", func(t *testing.T) { checkBackend(t, c) })
	c.MachineID = uid.Cluster{Min: 4088, Max: 4095}
	t.Run("Concurrent", func(t *testing.T) { testConcurrentAllocation(t, c) })
	c.MachineID = uid.Cluster{Min: 81, Max: 81}
	c.RenewInterval = 200 * time.Millisecond
	r := startNode(t, c)
	b := r.remote.(*etcdBackend)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := r.PublishServices(ctx, []string{"player"}); err != nil {
		t.Fatal(err)
	}
	if _, err := b.client.Revoke(ctx, b.lease); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-r.Lost():
		if !errors.Is(err, ErrLost) || r.Stats().LeaseValid {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal("撤销租约后未停止发号")
	}
	next := startNode(t, c)
	assertServices(t, next, "player", 0)
	if err := r.Stop(ctx); err != nil {
		t.Fatal(err)
	}
	if err := next.renew(ctx, next.lease.Load()); err != nil {
		t.Fatal(err)
	}
}

// 用真实 client-go 走 HTTP，仅模拟四种 Lease API，强制检查命名空间、选择器和乐观锁。
func kubeConfig(t *testing.T) Config {
	t.Helper()
	var mu sync.Mutex
	leases := map[string]coordination.Lease{}
	var history []coordination.Lease
	changed := make(chan struct{})
	var version int
	const path = "/apis/coordination.k8s.io/v1/namespaces/mote-test/leases"
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("watch") == "true" {
			cursor, err := strconv.Atoi(r.URL.Query().Get("resourceVersion"))
			if err != nil {
				t.Error(err)
				w.WriteHeader(400)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(200)
			w.(http.Flusher).Flush()
			for {
				mu.Lock()
				batch, signal := history[cursor:], changed
				mu.Unlock()
				for _, l := range batch {
					if err := json.NewEncoder(w).Encode(map[string]any{"type": "MODIFIED", "object": l}); err != nil {
						return
					}
					cursor++
				}
				w.(http.Flusher).Flush()
				select {
				case <-r.Context().Done():
					return
				case <-signal:
				}
			}
		}
		mu.Lock()
		defer mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		reply := func(v any) {
			if err := json.NewEncoder(w).Encode(v); err != nil {
				t.Error(err)
			}
		}
		conflict := func(reason metav1.StatusReason) {
			w.WriteHeader(http.StatusConflict)
			reply(metav1.Status{Status: metav1.StatusFailure, Reason: reason, Code: 409})
		}
		if r.URL.Path != path && !strings.HasPrefix(r.URL.Path, path+"/") {
			t.Error(r.URL)
			w.WriteHeader(404)
			return
		}
		name := strings.TrimPrefix(r.URL.Path, path+"/")
		if r.Method == "GET" {
			if r.URL.Path == path {
				if r.URL.Query().Get("labelSelector") != registryLabel+"=test" {
					t.Error(r.URL)
				}
				list := coordination.LeaseList{}
				list.ResourceVersion = strconv.Itoa(version)
				for _, l := range leases {
					list.Items = append(list.Items, l)
				}
				reply(list)
			} else if l, ok := leases[name]; ok {
				reply(l)
			} else {
				w.WriteHeader(404)
			}
			return
		}
		var l coordination.Lease
		if err := json.NewDecoder(r.Body).Decode(&l); err != nil {
			t.Error(err)
			w.WriteHeader(400)
			return
		}
		old, ok := leases[l.Name]
		switch r.Method {
		case "POST":
			if r.URL.Path != path || l.Labels[registryLabel] != "test" {
				t.Error(r.URL, l.Labels)
			}
			if ok {
				conflict(metav1.StatusReasonAlreadyExists)
				return
			}
		case "PUT":
			if name != l.Name || !ok || l.ResourceVersion != old.ResourceVersion {
				conflict(metav1.StatusReasonConflict)
				return
			}
		default:
			t.Error(r.Method)
			w.WriteHeader(405)
			return
		}
		version++
		l.ResourceVersion = strconv.Itoa(version)
		l.APIVersion = "coordination.k8s.io/v1"
		l.Kind = "Lease"
		history = append(history, l)
		close(changed)
		changed = make(chan struct{})
		leases[l.Name] = l
		reply(l)
	}))
	t.Cleanup(server.Close)
	file := filepath.Join(t.TempDir(), "kubeconfig")
	data := fmt.Sprintf("apiVersion: v1\nkind: Config\nclusters:\n- name: test\n  cluster: {server: %q}\ncontexts:\n- name: test\n  context: {cluster: test, namespace: mote-test, user: test}\ncurrent-context: test\nusers:\n- name: test\n  user: {}\n", server.URL)
	if err := os.WriteFile(file, []byte(data), 0600); err != nil {
		t.Fatal(err)
	}
	c := clusterConfig("")
	c.Namespace = "test"
	c.Backend = "kubernetes"
	c.Kubernetes.Kubeconfig = file
	return c
}

func TestKubernetes(t *testing.T) {
	c := kubeConfig(t)
	t.Run("Config", func(t *testing.T) {
		checkConfigFile(t, "kubernetes", fmt.Sprintf("kubernetes: {kubeconfig: %q}", c.Kubernetes.Kubeconfig))
	})
	t.Run("Lifecycle", func(t *testing.T) { checkBackend(t, c) })
	c.MachineID = uid.Cluster{Min: 4088, Max: 4095}
	testConcurrentAllocation(t, c)
}

func TestKubernetesTakeover(t *testing.T) {
	c := kubeConfig(t)
	c.MachineID.Max = c.MachineID.Min
	c.LeaseTTL = time.Second
	b, err := connectKubernetes(c)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	old := Node{InstanceID: "old", Services: []string{"player"}}
	if _, err := b.acquire(ctx, c, &old); err != nil {
		t.Fatal(err)
	}
	if err := b.publish(ctx, old); err != nil {
		t.Fatal(err)
	}
	records, err := b.records(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := b.renew(ctx, old); err != nil {
		t.Fatal(err)
	}
	n := Node{InstanceID: "new"}
	if _, err := b.claim(ctx, old.MachineID, &records.Items[0], &n); err == nil {
		t.Fatal("旧版本覆盖了续租结果")
	}
	if err := b.update(ctx, old, func(l *coordination.Lease) {
		ts := metav1.NewMicroTime(time.Now().Add(-time.Minute))
		l.Spec.RenewTime = &ts
	}); err != nil {
		t.Fatal(err)
	}
	if nodes, _, err := b.load(ctx); err != nil || len(nodes) != 0 {
		t.Fatal(nodes, err)
	}
	if _, err := b.acquire(ctx, c, &n); err != nil {
		t.Fatal(err)
	}
	if n.Generation != 2 {
		t.Fatal(n)
	}
	if err := b.renew(ctx, old); !errors.Is(err, ErrLost) {
		t.Fatal(err)
	}
	if err := b.release(ctx, old); !errors.Is(err, ErrLost) {
		t.Fatal(err)
	}
	if err := b.renew(ctx, n); err != nil {
		t.Fatal(err)
	}
}
