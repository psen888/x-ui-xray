package engine

import (
	gonet "net"
	"strconv"
	"testing"
	"time"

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
