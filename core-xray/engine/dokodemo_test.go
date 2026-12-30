package engine

import (
	"errors"
	gonet "net"
	"strconv"
	"testing"
	"time"

	xnet "github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/session"

	"x-ui/core"
	"x-ui/proxy"
)

// TestDokodemoRelay 中转入站无用户运行：TCP 原样转发到目标、UDP 入站正常加载，不计用户流量，
// 用户增删不重启中转入站
func TestDokodemoRelay(t *testing.T) {
	n := newNode(t)
	tcpIn := inboundOf(proxy.DokodemoDoor, proxy.TCP, proxy.SecurityNone,
		proxy.DokodemoSettings{Address: "127.0.0.1", Port: uint16(rawAddr.Port), Network: "tcp"})
	tcpIn.Port = freePort()
	udpIn := inboundOf(proxy.DokodemoDoor, proxy.TCP, proxy.SecurityNone,
		proxy.DokodemoSettings{Address: "127.0.0.1", Port: uint16(udpAddr.Port), Network: "udp"})
	udpIn.Port = freePort()
	ins := []proxy.NodeInbound{{ID: 1, Inbound: tcpIn}, {ID: 2, Inbound: udpIn}}

	// 没有任何用户时也能运行
	n.mustApply(t, ins)
	if len(n.running) != 2 {
		t.Fatalf("应运行 2 个中转入站，实际 %d 个", len(n.running))
	}
	tag := n.running[1].tag

	c, err := gonet.DialTimeout("tcp", gonet.JoinHostPort("127.0.0.1", strconv.Itoa(int(tcpIn.Port))), 3*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if err := transfer(c, 100<<10, 200<<10, 5*time.Second); err != nil {
		t.Fatalf("TCP 中转: %v", err)
	}
	c.Close()

	if got := n.limiter.TakeTraffic(); len(got) != 0 {
		t.Fatalf("中转不应计用户流量: %+v", got)
	}

	// 用户增删不重启中转入站
	n.mustApply(t, ins, userA)
	n.mustApply(t, ins)
	if n.running[1] == nil || n.running[1].tag != tag {
		t.Fatal("用户变化不应重启中转入站")
	}
}

// TestDokodemoBoundUser 中转绑定用户：流量计入该用户（只在 RelayUsers 里也行）；
// 用户被移出配置（禁用/到期/流量用完）后停止转发；改绑/解绑不重启入站
func TestDokodemoBoundUser(t *testing.T) {
	n := newNode(t)
	in := inboundOf(proxy.DokodemoDoor, proxy.TCP, proxy.SecurityNone,
		proxy.DokodemoSettings{Address: "127.0.0.1", Port: uint16(rawAddr.Port), Network: "tcp"})
	in.Port = freePort()
	bound := []proxy.NodeInbound{{ID: 1, UserID: userA.ID, Inbound: in}}

	apply := func(ins []proxy.NodeInbound, relayUsers ...proxy.NodeUser) {
		t.Helper()
		// 与 core/syncer 相同的顺序：先 Limiter 后 Engine
		n.limiter.Update(relayUsers)
		cfg := proxy.NodeConfig{Inbounds: ins, Certificates: []proxy.Certificate{testCert}, RelayUsers: relayUsers}
		if errs := n.Apply(cfg); len(errs) > 0 {
			t.Fatalf("应用配置失败: %v", errs)
		}
	}
	dial := func() (gonet.Conn, error) {
		return gonet.DialTimeout("tcp", gonet.JoinHostPort("127.0.0.1", strconv.Itoa(int(in.Port))), 3*time.Second)
	}

	apply(bound, userA)
	tag := n.running[1].tag
	c, err := dial()
	if err != nil {
		t.Fatal(err)
	}
	if err := transfer(c, 100<<10, 200<<10, 5*time.Second); err != nil {
		t.Fatalf("绑定用户中转: %v", err)
	}
	c.Close()
	got := n.limiter.TakeTraffic()
	if len(got) != 1 || got[0].UserID != userA.ID || got[0].Up < 100<<10 || got[0].Down < 200<<10 {
		t.Fatalf("中转流量应计入绑定用户: %+v", got)
	}
	if online := n.limiter.Online(); len(online) != 1 || online[0].UserID != userA.ID {
		t.Fatalf("绑定用户应显示在线: %+v", online)
	}

	// 用户移出配置后停止转发，但入站不重启
	apply(bound)
	if n.running[1] == nil || n.running[1].tag != tag {
		t.Fatal("用户变化不应重启中转入站")
	}
	c, err = dial()
	if err == nil {
		err = ping(c)
		c.Close()
	}
	if err == nil {
		t.Fatal("绑定用户不可用时中转应停止转发")
	}

	// 解绑后恢复不统计转发
	apply([]proxy.NodeInbound{{ID: 1, Inbound: in}})
	c, err = dial()
	if err != nil {
		t.Fatal(err)
	}
	if err := ping(c); err != nil {
		t.Fatalf("解绑后中转: %v", err)
	}
	c.Close()
	if got := n.limiter.TakeTraffic(); len(got) != 0 {
		t.Fatalf("解绑后不应计流量: %+v", got)
	}
	if n.running[1].tag != tag {
		t.Fatal("解绑不应重启中转入站")
	}
}

// TestDokodemoAutoPorts 自动按用户统计时面板展开的形态：同一中转目标、
// 每用户一个专属端口（合成入站 ID）分别计流量；某用户移出后其端口入站
// 随配置消失停转发，另一用户不受影响
func TestDokodemoAutoPorts(t *testing.T) {
	n := newNode(t)
	mk := func(id uint, user proxy.NodeUser) proxy.NodeInbound {
		in := inboundOf(proxy.DokodemoDoor, proxy.TCP, proxy.SecurityNone,
			proxy.DokodemoSettings{Address: "127.0.0.1", Port: uint16(rawAddr.Port), Network: "tcp"})
		in.Port = freePort()
		return proxy.NodeInbound{ID: id, UserID: user.ID, Inbound: in}
	}
	a := mk(1_000_000_001, userA)
	b := mk(1_000_000_002, userB)
	apply := func(ins []proxy.NodeInbound, users ...proxy.NodeUser) {
		t.Helper()
		n.limiter.Update(users)
		cfg := proxy.NodeConfig{Inbounds: ins, Certificates: []proxy.Certificate{testCert}, Users: users}
		if errs := n.Apply(cfg); len(errs) > 0 {
			t.Fatalf("应用配置失败: %v", errs)
		}
	}
	transferVia := func(in proxy.NodeInbound, up, down int) error {
		c, err := gonet.DialTimeout("tcp", gonet.JoinHostPort("127.0.0.1", strconv.Itoa(int(in.Port))), 3*time.Second)
		if err != nil {
			return err
		}
		defer c.Close()
		return transfer(c, up, down, 5*time.Second)
	}
	apply([]proxy.NodeInbound{a, b}, userA, userB)
	if err := transferVia(a, 100<<10, 200<<10); err != nil {
		t.Fatalf("A 专属端口中转: %v", err)
	}
	if err := transferVia(b, 50<<10, 60<<10); err != nil {
		t.Fatalf("B 专属端口中转: %v", err)
	}
	got := n.limiter.TakeTraffic()
	byUser := make(map[uint]proxy.UserTraffic, len(got))
	for _, tr := range got {
		byUser[tr.UserID] = tr
	}
	if byUser[userA.ID].Up < 100<<10 || byUser[userA.ID].Down < 200<<10 ||
		byUser[userB.ID].Up < 50<<10 || byUser[userA.ID].Up >= byUser[userB.ID].Up+100<<10 {
		t.Fatalf("两用户流量应分别统计: %+v", got)
	}
	// A 超额被面板移出：其专属端口入站消失，B 照常
	apply([]proxy.NodeInbound{b}, userB)
	if err := transferVia(a, 1024, 1024); err == nil {
		t.Fatal("移出用户的专属端口应停止转发")
	}
	if err := transferVia(b, 10<<10, 10<<10); err != nil {
		t.Fatalf("另一用户应不受影响: %v", err)
	}
}

// TestGateRelayDeviceLimit gate 层：绑定用户的中转入站按真实来源 IP 限设备数，
// limit=1 第二 IP 拒绝、第一台断开后可连；未绑定共享端口不限制（无法区分用户）
func TestGateRelayDeviceLimit(t *testing.T) {
	u := userA
	u.DeviceLimit = 1
	l := core.NewLimiter()
	l.Update([]proxy.NodeUser{u})
	g := newGate(l)
	g.open("relay-bound", true, u.Key(), false)
	g.open("relay-shared", true, "", false)
	g.open("relay-device-only", true, u.Key(), true)

	enter := func(tag, addr string) (func(), error) {
		in := &session.Inbound{Tag: tag, Source: xnet.TCPDestination(xnet.ParseAddress(addr), 12345)}
		_, leave, err := g.enter(in, func() {})
		return leave, err
	}
	leave1, err := enter("relay-bound", "1.1.1.1")
	if err != nil {
		t.Fatalf("第一台设备应能经绑定中转连接: %v", err)
	}
	if _, err := enter("relay-bound", "2.2.2.2"); !errors.Is(err, core.ErrTooManyDevices) {
		t.Fatalf("limit=1 第二 IP 应被拒，得到 %v", err)
	}
	// 未绑定共享端口：任意 IP 都不限制
	for _, addr := range []string{"1.1.1.1", "2.2.2.2", "3.3.3.3"} {
		leave, err := enter("relay-shared", addr)
		if err != nil {
			t.Fatalf("未绑定共享中转不应限制 %s: %v", addr, err)
		}
		leave()
	}
	// device-only 专属端口同样限设备：与绑定中转共用同一用户名额
	if _, err := enter("relay-device-only", "2.2.2.2"); !errors.Is(err, core.ErrTooManyDevices) {
		t.Fatalf("device-only limit=1 第二 IP 应被拒，得到 %v", err)
	}
	leave1()
	// lastActive 还在窗口内时名额仍占；这里只验证断开后同 IP 可重连，
	// 超窗释放由 core 的 TestRelayDeviceLimit 覆盖
	leave2, err := enter("relay-bound", "1.1.1.1")
	if err != nil {
		t.Fatalf("断开后同 IP 应能重连: %v", err)
	}
	leave2()
}

// TestDokodemoDeviceOnly 自有目标专属端口形态：绑定用户但 RelayDeviceOnly，
// 转发正常、不计流量（目标侧统计一次）；用户移出配置后停转发
func TestDokodemoDeviceOnly(t *testing.T) {
	n := newNode(t)
	in := inboundOf(proxy.DokodemoDoor, proxy.TCP, proxy.SecurityNone,
		proxy.DokodemoSettings{Address: "127.0.0.1", Port: uint16(rawAddr.Port), Network: "tcp"})
	in.Port = freePort()
	ins := []proxy.NodeInbound{{ID: 1, UserID: userA.ID, RelayDeviceOnly: true, Inbound: in}}
	apply := func(users ...proxy.NodeUser) {
		t.Helper()
		n.limiter.Update(users)
		cfg := proxy.NodeConfig{Inbounds: ins, Certificates: []proxy.Certificate{testCert}, RelayUsers: users}
		if errs := n.Apply(cfg); len(errs) > 0 {
			t.Fatalf("应用配置失败: %v", errs)
		}
	}
	apply(userA)
	c, err := gonet.DialTimeout("tcp", gonet.JoinHostPort("127.0.0.1", strconv.Itoa(int(in.Port))), 3*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if err := transfer(c, 100<<10, 200<<10, 5*time.Second); err != nil {
		t.Fatalf("device-only 中转: %v", err)
	}
	c.Close()
	if got := n.limiter.TakeTraffic(); len(got) != 0 {
		t.Fatalf("device-only 中转不应计流量: %+v", got)
	}
	apply()
	c, err = gonet.DialTimeout("tcp", gonet.JoinHostPort("127.0.0.1", strconv.Itoa(int(in.Port))), 3*time.Second)
	if err == nil {
		err = ping(c)
		c.Close()
	}
	if err == nil {
		t.Fatal("用户不可用时 device-only 中转应停止转发")
	}
}
