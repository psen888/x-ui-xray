package core

import (
	"cmp"
	"context"
	"errors"
	"net/netip"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/time/rate"

	"x-ui/proxy"
)

var (
	ErrUnknownUser    = errors.New("用户不可用")
	ErrTooManyDevices = errors.New("设备数超出上限")
)

// onlineWindow 是来源 IP 最后一次有流量后仍算在线的时长
const onlineWindow = 60 * time.Second

// minBurst 保证低速用户每次也能放行一个常见大小的数据块
const minBurst = 16 << 10

// Limiter 按用户限速、限设备数并统计流量，可并发使用
type Limiter struct {
	now func() time.Time
	mu  sync.Mutex
	// 键为 proxy.NodeUser.Key()
	users map[string]*user
	// 已移出配置但可能还有流量没取走的用户
	removed map[*user]struct{}
	// 豁免设备数的来源 IP（面板管理节点地址，经中转到达的连接来源是中转机 IP）
	exempt map[netip.Addr]bool
}

type user struct {
	id          uint
	speedMbps   uint
	deviceLimit uint
	up, down    meter
	devices     map[netip.Addr]*device
	// 在其他节点和其他内核上的在线 IP
	remote   []netip.Addr
	sessions map[*Session]struct{}
}

// meter 是一个方向上的流量计数和限速，limiter 为 nil 表示不限
type meter struct {
	bytes   atomic.Int64
	limiter atomic.Pointer[rate.Limiter]
}

// device 是一个来源 IP，由该 IP 上的所有连接共用
type device struct {
	lastActive atomic.Int64 // Unix 纳秒
	sessions   int
	// relaySessions 是中转入站上的连接数：中转侧有连接即占设备名额（见 AcceptRelay）
	relaySessions int
}

// Session 是一条已通过检查的连接
type Session struct {
	l     *Limiter
	u     *user
	ip    netip.Addr
	dev   *device
	relay bool
	// deviceOnly 是自有目标中转专属端口的连接：只占设备名额，
	// 不计流量、不限速（流量在目标入站统计一次）
	deviceOnly bool
	kick       func()
}

func NewLimiter() *Limiter {
	return &Limiter{now: time.Now, users: make(map[string]*user), removed: make(map[*user]struct{})}
}

// Update 换成新的用户列表，断开不在列表中的用户和已重置凭据的用户的连接
func (l *Limiter) Update(users []proxy.NodeUser) {
	var kicks []func()
	l.mu.Lock()
	next := make(map[string]*user, len(users))
	for _, nu := range users {
		key := nu.Key()
		u := l.users[key]
		if u == nil {
			u = &user{id: nu.ID, devices: make(map[netip.Addr]*device), sessions: make(map[*Session]struct{})}
		}
		u.setLimits(nu)
		next[key] = u
	}
	for key, u := range l.users {
		if next[key] == nil {
			l.removed[u] = struct{}{}
			for s := range u.sessions {
				kicks = append(kicks, s.kick)
			}
		}
	}
	l.users = next
	l.mu.Unlock()
	for _, kick := range kicks {
		kick()
	}
}

func (u *user) setLimits(nu proxy.NodeUser) {
	u.deviceLimit = nu.DeviceLimit
	if u.speedMbps == nu.SpeedMbps {
		return
	}
	u.speedMbps = nu.SpeedMbps
	u.up.setSpeed(nu.SpeedMbps)
	u.down.setSpeed(nu.SpeedMbps)
}

func (m *meter) setSpeed(mbps uint) {
	if mbps == 0 {
		m.limiter.Store(nil)
		return
	}
	bytesPerSec := float64(mbps) * 1e6 / 8
	m.limiter.Store(rate.NewLimiter(rate.Limit(bytesPerSec), max(int(bytesPerSec/10), minBurst)))
}

// SetExemptIPs 更新豁免设备数的来源 IP 列表（面板下发的管理节点地址）
func (l *Limiter) SetExemptIPs(ips []netip.Addr) {
	exempt := make(map[netip.Addr]bool, len(ips))
	for _, ip := range ips {
		exempt[ip.Unmap().WithZone("")] = true
	}
	l.mu.Lock()
	l.exempt = exempt
	l.mu.Unlock()
}

// SetRemote 更新各用户在其他节点和其他内核上的在线 IP，没有列出的用户视为没有
func (l *Limiter) SetRemote(online []proxy.UserOnline) {
	byID := make(map[uint][]netip.Addr, len(online))
	for _, o := range online {
		byID[o.UserID] = o.IPs
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, u := range l.users {
		u.remote = byID[u.id]
	}
}

// Accept 在认证出用户、开始转发前调用，key 为 proxy.NodeUser.Key()。用户不在当前配置中、
// 凭据已重置或设备数超出名额时返回错误，内核应关闭连接。之后用户被移出配置时，Limiter 调用 kick 断开这条连接
func (l *Limiter) Accept(key string, src netip.Addr, kick func()) (*Session, error) {
	return l.accept(key, src, kick, false, false)
}

// AcceptRelay 是中转入站（dokodemo-door 绑定用户/自动专属端口）连接的检查：
// 中转机能看到用户真实来源 IP 且知道用户，在中转侧按套餐 device_limit 限制，
// 目标侧看到的只是中转机 IP 并被豁免，不再重复计数。
// 与直连不同，中转连接有连接即占名额：客户端多路复用连接空闲时不产生流量，
// 只看 lastActive 会让名额被第二台设备拿走、两台同时可用。
// 未绑定用户的共享端口不走这里（无法区分用户，保持可用不限制）
func (l *Limiter) AcceptRelay(key string, src netip.Addr, kick func()) (*Session, error) {
	return l.accept(key, src, kick, true, false)
}

// AcceptRelayDeviceOnly 是自有目标自动中转专属端口的检查：与 AcceptRelay 一样
// 在中转侧按真实来源 IP 限设备数，但不计流量、不限速——目标是本面板管理入站，
// 流量已在目标侧按凭据用户统计一次，中转再计会双倍
func (l *Limiter) AcceptRelayDeviceOnly(key string, src netip.Addr, kick func()) (*Session, error) {
	return l.accept(key, src, kick, true, true)
}

func (l *Limiter) accept(key string, src netip.Addr, kick func(), relay, deviceOnly bool) (*Session, error) {
	src = src.Unmap().WithZone("")
	l.mu.Lock()
	defer l.mu.Unlock()
	u := l.users[key]
	if u == nil {
		return nil, ErrUnknownUser
	}
	if !l.exempt[src] && !u.hasSlot(src, l.now(), l.exempt, relay) {
		return nil, ErrTooManyDevices
	}
	dev := u.devices[src]
	if dev == nil {
		dev = &device{}
		u.devices[src] = dev
	}
	dev.lastActive.Store(l.now().UnixNano())
	dev.sessions++
	if relay {
		dev.relaySessions++
	}
	s := &Session{l: l, u: u, ip: src, dev: dev, relay: relay, deviceOnly: deviceOnly, kick: kick}
	u.sessions[s] = struct{}{}
	return s, nil
}

// hasSlot 判断 ip 能否使用，已在线的 IP 总是可以。豁免 IP（中转机）不占名额。
// relay 为 true 时在线判定把仍有连接的 IP 也算上（中转侧有连接占名额，
// 见 AcceptRelay）；直连侧保持只看最近流量窗口的原行为
func (u *user) hasSlot(ip netip.Addr, now time.Time, exempt map[netip.Addr]bool, relay bool) bool {
	if u.deviceLimit == 0 {
		return true
	}
	online := u.online(now)
	if relay {
		for addr, d := range u.devices {
			if d.sessions > 0 && !slices.Contains(online, addr) {
				online = append(online, addr)
			}
		}
	}
	if slices.Contains(online, ip) || slices.Contains(u.remote, ip) {
		return true
	}
	var count uint
	for _, o := range online {
		if !exempt[o] {
			count++
		}
	}
	for _, r := range u.remote {
		if !exempt[r] && !slices.Contains(online, r) {
			count++
		}
	}
	return count < u.deviceLimit
}

// online 返回本内核上的在线 IP，并清掉已离线且没有连接的
func (u *user) online(now time.Time) []netip.Addr {
	var ips []netip.Addr
	for ip, d := range u.devices {
		switch {
		case now.UnixNano()-d.lastActive.Load() <= int64(onlineWindow):
			ips = append(ips, ip)
		case d.sessions == 0:
			delete(u.devices, ip)
		}
	}
	return ips
}

// Online 返回各用户在本内核上的在线 IP，不含没有在线 IP 的用户
func (l *Limiter) Online() []proxy.UserOnline {
	now := l.now()
	var out []proxy.UserOnline
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, u := range l.users {
		ips := u.online(now)
		// 中转连接空闲超窗仍占名额，也要上报在线，其他节点才能把这个 IP 计入设备数
		for addr, d := range u.devices {
			if d.relaySessions > 0 && !slices.Contains(ips, addr) {
				ips = append(ips, addr)
			}
		}
		// 豁免 IP（中转机）不是用户设备，不上报在线，避免面板显示和跨节点计数
		ips = slices.DeleteFunc(ips, func(ip netip.Addr) bool { return l.exempt[ip] })
		if len(ips) > 0 {
			out = append(out, proxy.UserOnline{UserID: u.id, IPs: ips})
		}
	}
	return out
}

// TakeTraffic 取走上次调用以来的流量，按用户 ID 升序，不含没有流量的用户
func (l *Limiter) TakeTraffic() []proxy.UserTraffic {
	byID := make(map[uint]proxy.UserTraffic)
	take := func(u *user) {
		t := byID[u.id]
		t.UserID = u.id
		t.Up += u.up.bytes.Swap(0)
		t.Down += u.down.bytes.Swap(0)
		byID[u.id] = t
	}
	l.mu.Lock()
	for _, u := range l.users {
		take(u)
	}
	for u := range l.removed {
		take(u)
		if len(u.sessions) == 0 {
			delete(l.removed, u)
		}
	}
	l.mu.Unlock()

	var out []proxy.UserTraffic
	for _, t := range byID {
		if t.Up > 0 || t.Down > 0 {
			out = append(out, t)
		}
	}
	slices.SortFunc(out, func(a, b proxy.UserTraffic) int { return cmp.Compare(a.UserID, b.UserID) })
	return out
}

// Up 在转发客户端发来的 n 字节前调用：计入流量，超出限速时阻塞，直到可以发送或 ctx 结束
func (s *Session) Up(ctx context.Context, n int) error {
	return s.pass(ctx, &s.u.up, n)
}

// Down 在向客户端转发 n 字节前调用，行为同 Up
func (s *Session) Down(ctx context.Context, n int) error {
	return s.pass(ctx, &s.u.down, n)
}

func (s *Session) pass(ctx context.Context, m *meter, n int) error {
	s.dev.lastActive.Store(s.l.now().UnixNano())
	if s.deviceOnly {
		return nil
	}
	m.bytes.Add(int64(n))
	l := m.limiter.Load()
	if l == nil {
		return nil
	}
	// WaitN 一次不能超过桶容量
	for n > 0 {
		k := min(n, l.Burst())
		if err := l.WaitN(ctx, k); err != nil {
			return err
		}
		n -= k
	}
	return nil
}

// Close 在连接结束时调用一次
func (s *Session) Close() {
	s.l.mu.Lock()
	defer s.l.mu.Unlock()
	delete(s.u.sessions, s)
	s.dev.sessions--
	if s.relay {
		s.dev.relaySessions--
	}
}
