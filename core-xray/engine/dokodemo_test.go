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
