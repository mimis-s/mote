// Package repo 按业务用途限制存档访问。服务只注册所需的接口，连接和存档结构留在包内。
package repo

import (
	"context"
	"errors"
	"regexp"
	"strings"
	"time"

	"github.com/mimis-s/mote/framework/di"
	"github.com/mimis-s/mote/framework/uid"
)

var (
	ErrInvalidAccount = errors.New("repo: 非法账号")
	ErrNotFound       = errors.New("repo: 找不到匹配的角色")
	validName         = regexp.MustCompile(`^[a-z0-9_]{3,24}$`)
)

// Profile 是登录所需的资料副本，不暴露完整存档或持久化字段标签。
type Profile struct {
	Account  string // 规范化后的账号。
	PlayerID int64  // 持久化玩家编号。
	Attack   int32  // 当前攻击力。
}

// Login 只能按账号读取或首次创建角色，不能覆盖已有角色。
type Login interface {
	Load(ctx context.Context, account string) (Profile, error)
	LoadOrCreate(ctx context.Context, account string) (profile Profile, created bool, err error)
}

// Combat 只读。账号和玩家编号必须同时匹配。
type Combat interface {
	Attack(ctx context.Context, account string, playerID int64) (int32, error)
}

// RegisterPlayer 只在 Player 服务作用域注册。各仓储共用一个连接池。
func RegisterPlayer(scope *di.Container, initialAttack int32) error {
	if initialAttack <= 0 {
		return errors.New("repo: 初始攻击力必须为正数")
	}
	return scope.Add(
		di.Scoped[*store](),
		di.ScopeProvide(loginProvider{initialAttack: initialAttack}),
		di.ScopeProvide(combatProvider{}),
		di.ScopeProvide(inboxProvider{}),
	)
}

type loginProvider struct {
	initialAttack int32 // 创号属性由服务装配时指定。
}

func (p loginProvider) Constructor(s *store) (Login, error) {
	return &loginRepo{load: s.load, insert: s.create, initialAttack: p.initialAttack}, nil
}

type loginRepo struct {
	load          func(context.Context, string) (*record, error) // 只按账号读取。
	insert        func(context.Context, *record) (bool, error)   // 只新增，不更新。
	initialAttack int32                                          // 首次创建时的默认攻击力。
}

// 自动重连只能读取已有角色，过期会话不得触发创号。
func (r *loginRepo) Load(ctx context.Context, account string) (Profile, error) {
	p, _, err := r.lookup(ctx, account, false)
	return p, err
}

func (r *loginRepo) LoadOrCreate(ctx context.Context, account string) (Profile, bool, error) {
	return r.lookup(ctx, account, true)
}

func (r *loginRepo) lookup(ctx context.Context, account string, allowCreate bool) (Profile, bool, error) {
	name := strings.ToLower(strings.TrimSpace(account))
	if !validName.MatchString(name) {
		return Profile{}, false, ErrInvalidAccount
	}
	data, err := r.load(ctx, name)
	if err != nil {
		return Profile{}, false, err
	}
	created := false
	if data == nil {
		if !allowCreate {
			return Profile{}, false, ErrNotFound
		}
		id, err := uid.New()
		if err != nil {
			return Profile{}, false, err
		}
		data = &record{Account: name, PlayerID: int64(id), Attack: r.initialAttack, CreatedAt: time.Now().UTC()}
		created, err = r.insert(ctx, data)
		if err != nil {
			return Profile{}, false, err
		}
		// 同名并发创号时使用先写入者的编号和属性。
		if !created {
			data, err = r.load(ctx, name)
			if err != nil {
				return Profile{}, false, err
			}
			if data == nil {
				return Profile{}, false, errors.New("repo: 创建冲突后找不到角色")
			}
		}
	}
	return Profile{Account: data.Account, PlayerID: data.PlayerID, Attack: data.Attack}, created, nil
}

type combatProvider struct{}

func (combatProvider) Constructor(s *store) (Combat, error) {
	return &combatRepo{read: s.readAttack}, nil
}

type combatRepo struct {
	read func(context.Context, string, int64) (int32, error) // 只持有攻击力查询，不持有写入方法。
}

func (r *combatRepo) Attack(ctx context.Context, account string, playerID int64) (int32, error) {
	if playerID <= 0 || !validName.MatchString(account) {
		return 0, ErrNotFound
	}
	return r.read(ctx, account, playerID)
}
