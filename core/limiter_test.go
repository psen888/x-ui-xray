package core

import (
	"context"
	"errors"
	"net/netip"
	"slices"
	"testing"
	"time"

	"x-ui/proxy"
)

func ip(s string) netip.Addr { return netip.MustParseAddr(s) }

type clock struct{ t time.Time }

func newTestLimiter(users ...proxy.NodeUser) (*Limiter, *clock) {
	c := &clock{t: time.Unix(1_800_000_000, 0)}
	l := NewLimiter()
	l.now = func() time.Time { return c.t }
	l.Update(users)
	return l, c
}

func accept(t *testing.T, l *Limiter, u proxy.NodeUser, addr string, kick func()) *Session {
	t.Helper()
	s, err := l.Accept(u.Key(), ip(addr), kick)
	if err != nil {
		t.Fatalf("%s 应能连接: %v", addr, err)
	}
	return s
}

func TestDeviceLimit(t *testing.T) {
	u := proxy.NodeUser{ID: 1, UUID: "a", DeviceLimit: 2}
	l, c := newTestLimiter(u)
	ctx := context.Background()

	s1 := accept(t, l, u, "1.1.1.1", func() {})
	accept(t, l, u, "::ffff:1.1.1.1", func() {})
	l.SetRemote([]proxy.UserOnline{{UserID: 1, IPs: []netip.Addr{ip("1.1.1.1"), ip("2.2.2.2")}}})
	if _, err := l.Accept(u.Key(), ip("3.3.3.3"), nil); !errors.Is(err, ErrTooManyDevices) {
		t.Fatalf("本内核 1 个加其他节点 1 个已满，应拒绝，得到 %v", err)
	}
	s2 := accept(t, l, u, "2.2.2.2", func() {})

	l.SetRemote(nil)
	if _, err := l.Accept(u.Key(), ip("3.3.3.3"), nil); !errors.Is(err, ErrTooManyDevices) {
		t.Fatalf("本内核已有 2 个，应拒绝，得到 %v", err)
	}
	c.t = c.t.Add(onlineWindow)
	if err := s1.Up(ctx, 1); err != nil {
		t.Fatal(err)
	}
	c.t = c.t.Add(time.Second)
	// 2.2.2.2 的连接还在，但超过窗口没有流量，让出名额
	if got := l.Online(); len(got) != 1 || !slices.Equal(got[0].IPs, []netip.Addr{ip("1.1.1.1")}) {
		t.Fatalf("只有 1.1.1.1 在线，得到 %v", got)
	}
	accept(t, l, u, "3.3.3.3", func() {})
	if err := s2.Down(ctx, 1); err != nil {
		t.Fatalf("已建立的连接不受名额影响: %v", err)
	}
}

func TestUpdateKicks(t *testing.T) {
	a, b, c := proxy.NodeUser{ID: 1, UUID: "a"}, proxy.NodeUser{ID: 2, UUID: "b"}, proxy.NodeUser{ID: 3, UUID: "c"}
	l, _ := newTestLimiter(a, b, c)
	kicked := map[string]bool{}
	sa := accept(t, l, a, "1.1.1.1", func() { kicked["a"] = true })
	sb := accept(t, l, b, "1.1.1.1", func() { kicked["b"] = true })
	accept(t, l, c, "1.1.1.1", func() { kicked["c"] = true })
	ctx := context.Background()
	for _, s := range []*Session{sa, sb} {
		if err := s.Up(ctx, 10); err != nil {
			t.Fatal(err)
		}
	}

	rekeyed := b
	rekeyed.UUID = "b2"
	c.SpeedMbps, c.DeviceLimit = 10, 1
	l.Update([]proxy.NodeUser{rekeyed, c})
	if !kicked["a"] || !kicked["b"] || kicked["c"] {
		t.Fatalf("应断开被删除的 a 和重置凭据的 b，保留只改限制的 c: %v", kicked)
	}
	for _, u := range []proxy.NodeUser{a, b} {
		if _, err := l.Accept(u.Key(), ip("1.1.1.1"), nil); !errors.Is(err, ErrUnknownUser) {
			t.Fatalf("用户 %d 的旧凭据应被拒绝，得到 %v", u.ID, err)
		}
	}

	if err := accept(t, l, rekeyed, "1.1.1.1", func() {}).Down(ctx, 5); err != nil {
		t.Fatal(err)
	}
	want := []proxy.UserTraffic{{UserID: 1, Up: 10}, {UserID: 2, Up: 10, Down: 5}}
	if got := l.TakeTraffic(); !slices.Equal(got, want) {
		t.Fatalf("被移除用户的流量也要上报，同一用户新旧凭据合并: %v", got)
	}
	// 断开前最后转发的流量
	if err := sa.Down(ctx, 7); err != nil {
		t.Fatal(err)
	}
	sa.Close()
	sb.Close()
	if got := l.TakeTraffic(); !slices.Equal(got, []proxy.UserTraffic{{UserID: 1, Down: 7}}) {
		t.Fatalf("连接关闭前的流量不能丢: %v", got)
	}
	if got := l.TakeTraffic(); got != nil || len(l.removed) != 0 {
		t.Fatalf("取完后应清掉已移除的用户: %v %d", got, len(l.removed))
	}
}

func TestSpeedLimit(t *testing.T) {
	u := proxy.NodeUser{ID: 1, UUID: "a", SpeedMbps: 8} // 每秒 1 MB，桶容量 0.1 MB
	l, _ := newTestLimiter(u)
	s1, s2 := accept(t, l, u, "1.1.1.1", func() {}), accept(t, l, u, "2.2.2.2", func() {})
	ctx := context.Background()

	start := time.Now()
	errs := make(chan error, 2)
	for _, s := range []*Session{s1, s2} {
		go func() { errs <- s.Down(ctx, 250_000) }()
	}
	for range 2 {
		if err := <-errs; err != nil {
			t.Fatal(err)
		}
	}
	if d := time.Since(start); d < 350*time.Millisecond || d > 600*time.Millisecond {
		t.Fatalf("两条连接共用 1 MB/s，共 0.5 MB 应约用 0.4 秒，实际 %v", d)
	}
	start = time.Now()
	if err := s1.Up(ctx, 50_000); err != nil || time.Since(start) > 50*time.Millisecond {
		t.Fatalf("上行与下行分别限速: %v %v", err, time.Since(start))
	}

	ctx, cancel := context.WithCancel(ctx)
	go func() { errs <- s1.Down(ctx, 100_000_000) }()
	cancel()
	if err := <-errs; err == nil {
		t.Fatal("ctx 结束后应停止等待")
	}
	u.SpeedMbps = 0
	l.Update([]proxy.NodeUser{u})
	start = time.Now()
	if err := s1.Down(context.Background(), 100_000_000); err != nil || time.Since(start) > 50*time.Millisecond {
		t.Fatalf("取消限速后对已有连接生效: %v %v", err, time.Since(start))
	}
}

// TestExemptIPs 中转机 IP 不占设备数：device_limit=1 时中转 IP 与用户 IP 同时在线不拒绝，
// 两个普通 IP 仍拒绝；豁免 IP 不上报在线，流量照常统计
func TestExemptIPs(t *testing.T) {
	u := proxy.NodeUser{ID: 1, UUID: "a", DeviceLimit: 1}
	l, _ := newTestLimiter(u)
	l.SetExemptIPs([]netip.Addr{ip("9.9.9.9")})

	relay := accept(t, l, u, "9.9.9.9", func() {})
	accept(t, l, u, "1.1.1.1", func() {})
	if _, err := l.Accept(u.Key(), ip("2.2.2.2"), nil); !errors.Is(err, ErrTooManyDevices) {
		t.Fatalf("两个普通 IP 应拒绝，得到 %v", err)
	}
	// 其他节点上报的在线 IP 里含中转机 IP 也不占名额
	l2, _ := newTestLimiter(u)
	l2.SetExemptIPs([]netip.Addr{ip("9.9.9.9")})
	l2.SetRemote([]proxy.UserOnline{{UserID: 1, IPs: []netip.Addr{ip("9.9.9.9")}}})
	accept(t, l2, u, "1.1.1.1", func() {})

	if got := l.Online(); len(got) != 1 || !slices.Equal(got[0].IPs, []netip.Addr{ip("1.1.1.1")}) {
		t.Fatalf("在线只应含用户 IP，不含中转机 IP: %v", got)
	}
	if err := relay.Up(context.Background(), 100); err != nil {
		t.Fatal(err)
	}
	if got := l.TakeTraffic(); !slices.Equal(got, []proxy.UserTraffic{{UserID: 1, Up: 100}}) {
		t.Fatalf("中转连接流量应照常统计: %v", got)
	}
}

// TestRelayDeviceLimit 中转侧设备数限制：limit=1 时第二 IP 被拒；
// 中转连接空闲超过窗口仍占名额（与直连不同）；断开并超窗后释放；
// 空闲中转连接仍上报在线，供其他节点计数
func TestRelayDeviceLimit(t *testing.T) {
	u := proxy.NodeUser{ID: 1, UUID: "a", DeviceLimit: 1}
	l, c := newTestLimiter(u)

	s1, err := l.AcceptRelay(u.Key(), ip("1.1.1.1"), func() {})
	if err != nil {
		t.Fatalf("第一台设备应能经中转连接: %v", err)
	}
	if _, err := l.AcceptRelay(u.Key(), ip("2.2.2.2"), nil); !errors.Is(err, ErrTooManyDevices) {
		t.Fatalf("limit=1 第二 IP 应被拒，得到 %v", err)
	}
	// 同 IP 再开连接可以
	s1b, err := l.AcceptRelay(u.Key(), ip("1.1.1.1"), func() {})
	if err != nil {
		t.Fatalf("同 IP 应能再连: %v", err)
	}
	s1b.Close()

	// 空闲超过窗口：直连侧会让出名额，中转侧有连接仍占
	c.t = c.t.Add(onlineWindow + time.Second)
	if _, err := l.AcceptRelay(u.Key(), ip("2.2.2.2"), nil); !errors.Is(err, ErrTooManyDevices) {
		t.Fatalf("中转连接空闲超窗仍应占名额，得到 %v", err)
	}
	if got := l.Online(); len(got) != 1 || !slices.Equal(got[0].IPs, []netip.Addr{ip("1.1.1.1")}) {
		t.Fatalf("空闲中转连接应仍上报在线: %v", got)
	}

	// 断开后（已超窗）名额释放
	s1.Close()
	s2, err := l.AcceptRelay(u.Key(), ip("2.2.2.2"), func() {})
	if err != nil {
		t.Fatalf("断开后第二 IP 应能连接: %v", err)
	}
	s2.Close()

	// 直连侧行为不变：空闲超窗让出名额
	l2, c2 := newTestLimiter(u)
	accept(t, l2, u, "1.1.1.1", func() {})
	c2.t = c2.t.Add(onlineWindow + time.Second)
	accept(t, l2, u, "2.2.2.2", func() {})

	// 其他节点在线 IP 也计入中转侧名额
	l3, _ := newTestLimiter(u)
	l3.SetRemote([]proxy.UserOnline{{UserID: 1, IPs: []netip.Addr{ip("3.3.3.3")}}})
	if _, err := l3.AcceptRelay(u.Key(), ip("1.1.1.1"), nil); !errors.Is(err, ErrTooManyDevices) {
		t.Fatalf("其他节点已有 1 个 IP，中转侧应拒绝新 IP，得到 %v", err)
	}
}

// TestRelayDeviceOnlyLimit 自有目标中转专属端口：limit=1 第二 IP 被拒、
// 空闲超窗仍占名额；上下行不计流量（目标侧统计一次，不双计），
// 也不受限速影响
func TestRelayDeviceOnlyLimit(t *testing.T) {
	u := proxy.NodeUser{ID: 1, UUID: "a", DeviceLimit: 1, SpeedMbps: 1}
	l, c := newTestLimiter(u)

	s1, err := l.AcceptRelayDeviceOnly(u.Key(), ip("1.1.1.1"), func() {})
	if err != nil {
		t.Fatalf("第一台设备应能经专属端口连接: %v", err)
	}
	if _, err := l.AcceptRelayDeviceOnly(u.Key(), ip("2.2.2.2"), nil); !errors.Is(err, ErrTooManyDevices) {
		t.Fatalf("limit=1 第二 IP 应被拒，得到 %v", err)
	}
	c.t = c.t.Add(onlineWindow + time.Second)
	if _, err := l.AcceptRelayDeviceOnly(u.Key(), ip("2.2.2.2"), nil); !errors.Is(err, ErrTooManyDevices) {
		t.Fatalf("空闲超窗仍应占名额，得到 %v", err)
	}
	// 大流量不计入、不被限速阻塞
	start := time.Now()
	if err := s1.Up(context.Background(), 100_000_000); err != nil {
		t.Fatal(err)
	}
	if err := s1.Down(context.Background(), 100_000_000); err != nil {
		t.Fatal(err)
	}
	if time.Since(start) > time.Second {
		t.Fatalf("device-only 连接不应被限速: %v", time.Since(start))
	}
	if got := l.TakeTraffic(); len(got) != 0 {
		t.Fatalf("device-only 连接不应计流量（目标侧统计一次）: %+v", got)
	}
	s1.Close()
}
