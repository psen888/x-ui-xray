package engine

import (
	"context"
	"errors"
	"net/netip"
	"sync"

	"github.com/xtls/xray-core/app/dispatcher"
	"github.com/xtls/xray-core/common"
	"github.com/xtls/xray-core/common/buf"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/session"
	"github.com/xtls/xray-core/features/routing"
	"github.com/xtls/xray-core/transport"
	"github.com/xtls/xray-core/transport/pipe"
	"google.golang.org/protobuf/types/known/emptypb"

	"x-ui/core"
)

var (
	errInboundClosed = errors.New("入站已停止")
	errNoUser        = errors.New("连接没有对应的用户")
)

// noSplice 是 session.Inbound.CanSpliceCopy 中表示禁用 splice 的取值
const noSplice = 3

// gate 决定一条连接能否转发，并按入站记录转发中的连接
type gate struct {
	limiter *core.Limiter
	mu      sync.Mutex
	// 键为入站的 tag，不在其中的入站视为已停止
	conns map[string]map[*conn]struct{}
	// relay 为中转入站的 tag 到绑定用户：key 空串表示未绑定，不限流、不计流量；
	// 绑定了但用户不在当前配置中时 key 是一个 Limiter 里不存在的 Key，连接会被拒绝；
	// deviceOnly 表示自有目标专属端口，只限设备数不计流量
	relay map[string]relayBinding
}

type conn struct{ cancel context.CancelFunc }

type relayBinding struct {
	key        string
	deviceOnly bool
}

func newGate(l *core.Limiter) *gate {
	return &gate{limiter: l, conns: make(map[string]map[*conn]struct{}), relay: make(map[string]relayBinding)}
}

// open 登记入站；relay 为 true 时 userKey 是中转绑定的用户 Key，未绑定传空串
func (g *gate) open(tag string, relay bool, userKey string, deviceOnly bool) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.conns[tag] = make(map[*conn]struct{})
	if relay {
		g.relay[tag] = relayBinding{userKey, deviceOnly}
	}
}

// setRelayUser 更新运行中中转入站绑定的用户，不重启入站；已有连接继续按原用户计流量，
// 用户被移出配置时由 Limiter 断开
func (g *gate) setRelayUser(tag, userKey string, deviceOnly bool) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if _, ok := g.relay[tag]; ok {
		g.relay[tag] = relayBinding{userKey, deviceOnly}
	}
}

// close 断开入站的全部连接，并拒绝还在握手的和多路复用连接中新开的
func (g *gate) close(tag string) {
	g.mu.Lock()
	defer g.mu.Unlock()
	for c := range g.conns[tag] {
		c.cancel() // 只取消 ctx，不会回头申请 g.mu
	}
	delete(g.conns, tag)
	delete(g.relay, tag)
}

// enter 登记一条连接并交给 Limiter 检查，通过时返回会话和结束时要调用的函数
func (g *gate) enter(in *session.Inbound, cancel context.CancelFunc) (*core.Session, func(), error) {
	if in == nil {
		return nil, nil, errNoUser
	}
	g.mu.Lock()
	binding, relay := g.relay[in.Tag]
	g.mu.Unlock()
	if in.User == nil && !relay {
		return nil, nil, errNoUser
	}
	if !in.Source.IsValid() || !in.Source.Address.Family().IsIP() {
		return nil, nil, errors.New("无法识别来源 IP")
	}
	src, _ := netip.AddrFromSlice(in.Source.Address.IP())

	c := &conn{cancel: cancel}
	g.mu.Lock()
	conns, ok := g.conns[in.Tag]
	if ok {
		conns[c] = struct{}{}
	}
	g.mu.Unlock()
	if !ok {
		return nil, nil, errInboundClosed
	}
	leave := func() {
		g.mu.Lock()
		delete(conns, c)
		g.mu.Unlock()
	}
	if relay && binding.key == "" {
		// 未绑定的中转连接不对应用户：不限流、不计流量，返回空会话
		return nil, leave, nil
	}
	key := binding.key
	if !relay {
		key = in.User.Email
	}
	// 中转绑定/专属端口连接在中转侧限设备数（真实来源 IP、有连接占名额），
	// 直连连接保持原判定
	accept := g.limiter.Accept
	if relay && binding.deviceOnly {
		accept = g.limiter.AcceptRelayDeviceOnly
	} else if relay {
		accept = g.limiter.AcceptRelay
	}
	s, err := accept(key, src, cancel)
	if err != nil {
		leave()
		return nil, nil, err
	}
	return s, func() { s.Close(); leave() }, nil
}

// limitedDispatcher 包住 Xray 的默认分发器，所有连接在转发前经过 gate
type limitedDispatcher struct {
	routing.Dispatcher
	gate *gate
}

type gateKey struct{}

// Xray 按配置消息的类型查找组件，这里占用 emptypb.Empty；gate 通过创建实例时的 ctx 传入
func init() {
	common.Must(common.RegisterConfig((*emptypb.Empty)(nil), func(ctx context.Context, _ any) (any, error) {
		inner, err := common.CreateObject(ctx, &dispatcher.Config{})
		if err != nil {
			return nil, err
		}
		return &limitedDispatcher{inner.(routing.Dispatcher), ctx.Value(gateKey{}).(*gate)}, nil
	}))
}

// Dispatch 返回未包装的 pipe：Xray 的 XUDP 会把返回的 Reader 断言为 *pipe.Reader
func (d *limitedDispatcher) Dispatch(ctx context.Context, dest net.Destination) (*transport.Link, error) {
	opts := pipe.OptionsFromContext(ctx)
	upReader, upWriter := pipe.New(opts...)
	downReader, downWriter := pipe.New(opts...)
	go func() {
		// 被拒绝的连接由 DispatchLink 中断两端，调用方从 pipe 上感知
		_ = d.DispatchLink(ctx, dest, &transport.Link{Reader: upReader, Writer: downWriter})
	}()
	return &transport.Link{Reader: downReader, Writer: upWriter}, nil
}

func (d *limitedDispatcher) DispatchLink(ctx context.Context, dest net.Destination, link *transport.Link) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	in := session.InboundFromContext(ctx)
	s, leave, err := d.gate.enter(in, cancel)
	if err != nil {
		common.Interrupt(link.Reader)
		common.Interrupt(link.Writer)
		return err
	}
	defer leave()
	if s == nil {
		return d.Dispatcher.DispatchLink(ctx, dest, link)
	}
	// splice 让系统直接在两个连接之间拷贝下行数据，不经过下面的 limitedWriter
	in.CanSpliceCopy = noSplice
	return d.Dispatcher.DispatchLink(ctx, dest, &transport.Link{
		Reader: &limitedReader{link.Reader, ctx, s},
		Writer: &limitedWriter{link.Writer, ctx, s},
	})
}

type limitedReader struct {
	buf.Reader
	ctx context.Context
	s   *core.Session
}

func (r *limitedReader) ReadMultiBuffer() (buf.MultiBuffer, error) {
	mb, err := r.Reader.ReadMultiBuffer()
	if n := int(mb.Len()); n > 0 {
		if lerr := r.s.Up(r.ctx, n); lerr != nil {
			buf.ReleaseMulti(mb)
			return nil, lerr
		}
	}
	return mb, err
}

func (r *limitedReader) Interrupt() { common.Interrupt(r.Reader) }

type limitedWriter struct {
	buf.Writer
	ctx context.Context
	s   *core.Session
}

func (w *limitedWriter) WriteMultiBuffer(mb buf.MultiBuffer) error {
	if err := w.s.Down(w.ctx, int(mb.Len())); err != nil {
		buf.ReleaseMulti(mb)
		return err
	}
	return w.Writer.WriteMultiBuffer(mb)
}

func (w *limitedWriter) Close() error { return common.Close(w.Writer) }
func (w *limitedWriter) Interrupt()   { common.Interrupt(w.Writer) }
