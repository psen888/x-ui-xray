// Package engine 用 xray-core 实现 core.Engine
package engine

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log"
	"maps"
	"slices"

	"github.com/xtls/xray-core/app/dispatcher"
	cserial "github.com/xtls/xray-core/common/serial"
	xcore "github.com/xtls/xray-core/core"
	"github.com/xtls/xray-core/features/inbound"
	"github.com/xtls/xray-core/infra/conf/serial"
	_ "github.com/xtls/xray-core/main/distro/all"
	xproxy "github.com/xtls/xray-core/proxy"
	"google.golang.org/protobuf/types/known/emptypb"

	"x-ui/core"
	"x-ui/proxy"
)

const baseConfig = `{"log":{"loglevel":"warning","access":"none"},"outbounds":[{"protocol":"freedom"}]}`

// Engine 持有一个一直运行的 Xray 实例，入站在其中动态增删
type Engine struct {
	xray     *xcore.Instance
	inbounds inbound.Manager
	gate     *gate
	running  map[uint]*runningInbound
	// 已启动过的入站数，用来生成不重复的 tag
	started uint64
}

type runningInbound struct {
	spec *inboundSpec
	// 每次重新启动都换新，旧连接因此不会被当作新入站的连接
	tag string
	// 键为 proxy.NodeUser.Key()
	users map[string]proxy.NodeUser
}

var _ core.Engine = (*Engine)(nil)

func New(l *core.Limiter) (*Engine, error) {
	c, err := serial.DecodeJSONConfig(bytes.NewReader([]byte(baseConfig)))
	if err != nil {
		return nil, err
	}
	cfg, err := c.Build()
	if err != nil {
		return nil, err
	}
	original := cserial.ToTypedMessage(&dispatcher.Config{}).Type
	i := slices.IndexFunc(cfg.App, func(a *cserial.TypedMessage) bool { return a.Type == original })
	if i < 0 {
		return nil, errors.New("Xray 配置中没有默认分发器")
	}
	cfg.App[i] = cserial.ToTypedMessage(&emptypb.Empty{})

	g := newGate(l)
	x, err := xcore.NewWithContext(context.WithValue(context.Background(), gateKey{}, g), cfg)
	if err != nil {
		return nil, err
	}
	if err := x.Start(); err != nil {
		return nil, err
	}
	return &Engine{
		xray: x, gate: g, running: make(map[uint]*runningInbound),
		inbounds: x.GetFeature(inbound.ManagerType()).(inbound.Manager),
	}, nil
}

func (e *Engine) Apply(cfg proxy.NodeConfig) map[uint]error {
	errs := make(map[uint]error)
	want := make(map[uint]*inboundSpec)
	users := make(map[string]proxy.NodeUser, len(cfg.Users))
	for _, u := range cfg.Users {
		users[u.Key()] = u
	}
	// 中转绑定的用户可能只在 RelayUsers 里（不能使用普通入站）
	byID := make(map[uint]proxy.NodeUser, len(cfg.Users)+len(cfg.RelayUsers))
	for _, u := range cfg.Users {
		byID[u.ID] = u
	}
	for _, u := range cfg.RelayUsers {
		byID[u.ID] = u
	}
	for _, in := range cfg.Inbounds {
		// 没有用户时普通入站不能监听（Shadowsocks 会退化为单用户模式），中转入站无用户照常运行
		if len(users) == 0 && in.Protocol != proxy.DokodemoDoor {
			continue
		}
		spec, err := newInboundSpec(in, cfg.Certificates)
		if err != nil {
			errs[in.ID] = err
			continue
		}
		want[in.ID] = spec
	}
	// 先全部停完再启动，入站之间才能互换端口
	for id, r := range e.running {
		if spec := want[id]; spec == nil || !spec.equal(r.spec) {
			e.stop(r)
			delete(e.running, id)
		}
	}
	for id, spec := range want {
		var err error
		if r := e.running[id]; r != nil {
			r.spec = spec
			if spec.relay() {
				e.gate.setRelayUser(r.tag, relayUserKey(spec, byID), spec.relayDeviceOnly)
			}
			err = e.updateUsers(r, users)
		} else {
			e.started++
			r = &runningInbound{spec: spec, tag: fmt.Sprintf("in-%d-%d", id, e.started), users: users}
			e.gate.open(r.tag, spec.relay(), relayUserKey(spec, byID), spec.relayDeviceOnly)
			e.running[id] = r
			err = e.listen(r)
		}
		if err != nil {
			e.gate.close(e.running[id].tag)
			delete(e.running, id)
			errs[id] = err
		}
	}
	return errs
}

// listen 按 r 的配置和用户启动入站
func (e *Engine) listen(r *runningInbound) error {
	if err := r.spec.checkPort(); err != nil {
		return err
	}
	cfg, err := r.spec.build(r.tag, slices.Collect(maps.Values(r.users)))
	if err != nil {
		return err
	}
	if err := xcore.AddInboundHandler(e.xray, cfg); err != nil {
		e.unlisten(r) // 启动失败的入站仍留在管理器里
		return err
	}
	return nil
}

// unlisten 停止监听，已有连接不受影响
func (e *Engine) unlisten(r *runningInbound) {
	if err := e.inbounds.RemoveHandler(context.Background(), r.tag); err != nil {
		log.Printf("停止入站 %s: %v", r.tag, err)
	}
	if r.spec.http3() {
		if err := listening.release(r.spec.In.Port); err != nil {
			log.Printf("释放入站 %s 的端口: %v", r.tag, err)
		}
	}
}

func (e *Engine) stop(r *runningInbound) {
	e.unlisten(r)
	e.gate.close(r.tag)
}

// updateUsers 把运行中入站的用户换成 users，不影响仍在列表中的用户的连接
func (e *Engine) updateUsers(r *runningInbound, users map[string]proxy.NodeUser) error {
	if r.spec.relay() {
		r.users = users
		return nil
	}
	old := r.users
	r.users = users
	var added []proxy.NodeUser
	var removed []string
	for key, u := range users {
		if _, ok := old[key]; !ok {
			added = append(added, u)
		}
	}
	for key := range old {
		if _, ok := users[key]; !ok {
			removed = append(removed, key)
		}
	}
	if len(added) == 0 && len(removed) == 0 {
		return nil
	}
	if !r.spec.userListFrozen() {
		err := e.patchUsers(r, added, removed)
		if err == nil {
			return nil
		}
		log.Printf("入站 %s 增删用户失败，重新启动: %v", r.tag, err)
	}
	e.unlisten(r)
	return e.listen(r)
}

func (e *Engine) patchUsers(r *runningInbound, added []proxy.NodeUser, removed []string) error {
	ctx := context.Background()
	h, err := e.inbounds.GetHandler(ctx, r.tag)
	if err != nil {
		return err
	}
	gi, ok := h.(xproxy.GetInbound)
	if !ok {
		return fmt.Errorf("%T 不提供入站对象", h)
	}
	manager, ok := gi.GetInbound().(xproxy.UserManager)
	if !ok {
		return fmt.Errorf("%T 不支持增删用户", gi.GetInbound())
	}
	for _, key := range removed {
		if err := manager.RemoveUser(ctx, key); err != nil {
			return err
		}
	}
	if len(added) == 0 {
		return nil
	}
	list, err := r.spec.xrayUsers(r.tag, added)
	if err != nil {
		return err
	}
	for _, u := range list {
		mu, err := u.ToMemoryUser()
		if err != nil {
			return err
		}
		if err := manager.AddUser(ctx, mu); err != nil {
			return err
		}
	}
	return nil
}

func (e *Engine) Close() error {
	for id, r := range e.running {
		e.stop(r)
		delete(e.running, id)
	}
	return e.xray.Close()
}

// relayUserKey 返回中转绑定用户在 Limiter 中的 Key：未绑定为空串（不统计）；
// 绑定了但用户不在配置中（禁用/到期/流量用完，面板不再下发）时返回一个不存在的 Key，
// gate 据此拒绝连接，与普通入站用户不可用时无法认证一致
func relayUserKey(spec *inboundSpec, byID map[uint]proxy.NodeUser) string {
	if !spec.relay() || spec.relayUserID == 0 {
		return ""
	}
	if u, ok := byID[spec.relayUserID]; ok {
		return u.Key()
	}
	return fmt.Sprintf("relay-user-%d", spec.relayUserID)
}
