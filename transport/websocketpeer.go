package transport

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gorilla/websocket"

	"github.com/ironflock/nexus/v3/stdlog"
	"github.com/ironflock/nexus/v3/transport/serialize"
	"github.com/ironflock/nexus/v3/wamp"
)

// DialFunc is an alternate Dial function for the websocket dialer.
type DialFunc func(network, addr string) (net.Conn, error)

// WebsocketConfig is used to configure client websocket settings.
type WebsocketConfig struct {
	// Supplies alternate Dial function for the websocket dialer. See
	// https://godoc.org/github.com/gorilla/websocket#Dialer
	Dial DialFunc

	// Request per message write compression, if allowed by server.
	EnableCompression bool `json:"enable_compression"`

	// If provided when configuring websocket client, cookies from server are
	// put in here. This allows cookies to be stored and then sent back to the
	// server in subsequent websocket connections. Cookies may be used to
	// identify returning clients, and can be used to authenticate clients.
	Jar http.CookieJar

	// ProxyURL is an optional URL of the proxy to use for websocket requests.
	// If not defined, the proxy defined by the environment is used if defined.
	ProxyURL string

	// KeepAlive configures a websocket "ping/pong" heartbeat when set to a
	// non-zero value. KeepAlive is the interval between websocket "pings". If
	// a "pong" response is not received after 2 intervals have elapsed then
	// the websocket connection is closed.
	KeepAlive time.Duration
}

// WebsocketConnection is the interface that a websocket connection must implement.
type WebsocketConnection interface {
	Close() error
	WriteControl(messageType int, data []byte, deadline time.Time) error
	WriteMessage(messageType int, data []byte) error
	ReadMessage() (messageType int, p []byte, err error)
	SetPongHandler(h func(appData string) error)
	SetPingHandler(h func(appData string) error)
	Subprotocol() string
}

// WebsocketError is returned on failure to connect to a websocket, and
// contains the http response if one is available.
type WebsocketError struct {
	Err      error
	Response *http.Response
}

// Error returns a string describing the failure to connect to a websocket.
func (e *WebsocketError) Error() string {
	if e.Response == nil {
		return e.Err.Error()
	}
	return fmt.Sprintf("%s: %s", e.Err, e.Response.Status)
}

// websocketPeer implements the Peer interface, connecting the Send and Recv
// methods to a websocket.
type websocketPeer struct {
	conn        WebsocketConnection
	serializer  serialize.Serializer
	payloadType int

	// keepAlive is the configured ping interval. Zero disables pings AND
	// the read-deadline mechanism.
	keepAlive time.Duration

	// Used to signal the websocket is closed explicitly.
	closed chan struct{}

	// Closed by Close to ask the send loop to flush what is already queued
	// and exit. See flush.
	flushReq chan struct{}

	// Channels communicate with router.
	rd chan wamp.Message
	wr chan wamp.Message

	cancelSender context.CancelFunc
	ctxSender    context.Context

	recvDone   chan struct{}
	writerDone chan struct{}

	closeOnce sync.Once

	log stdlog.StdLog
}

// readDeadliner is satisfied by gorilla/websocket.Conn and any other
// WebsocketConnection implementation that exposes a read deadline. The
// interface is type-asserted at runtime so adding read-deadline support
// does not require a breaking change to the WebsocketConnection
// interface; mocks and exotic transports that don't implement it simply
// fall back to the pre-existing pong-counter keepalive.
type readDeadliner interface {
	SetReadDeadline(t time.Time) error
}

// writeDeadliner is readDeadliner's write-side twin, type-asserted the same
// way.
type writeDeadliner interface {
	SetWriteDeadline(t time.Time) error
}

const (
	// WAMP uses the following websocket subprotocol identifiers for unbatched
	// modes:
	jsonWebsocketProtocol    = "wamp.2.json"
	msgpackWebsocketProtocol = "wamp.2.msgpack"
	cborWebsocketProtocol    = "wamp.2.cbor"

	ctrlTimeout = 5 * time.Second

	// writeTimeout bounds one frame write. A peer that stops draining its
	// socket while the connection stays up otherwise parks the writer in
	// WriteMessage for good, and with it everything queued behind it.
	// Generous, so a large frame on a slow link still gets through; the
	// keepalive read deadline is the fast path for a dead peer.
	writeTimeout = 60 * time.Second
)

// ConnectWebsocketPeer creates a new websocket client with the specified
// config, connects the client to the websocket server at the specified URL,
// and returns the connected websocket peer.
//
// The provided Context must be non-nil. If the context expires before the
// connection is complete, an error is returned. Once successfully connected,
// any expiration of the context will not affect the connection.
func ConnectWebsocketPeer(ctx context.Context, routerURL string, serialization serialize.Serialization, tlsConfig *tls.Config, logger stdlog.StdLog, wsCfg *WebsocketConfig) (wamp.Peer, error) { //nolint:lll
	var (
		protocols   []string
		payloadType int
		serializer  serialize.Serializer
	)

	switch serialization {
	case serialize.AUTO:
		protocols = []string{jsonWebsocketProtocol, cborWebsocketProtocol, msgpackWebsocketProtocol}
	case serialize.JSON:
		protocols = []string{jsonWebsocketProtocol}
	case serialize.MSGPACK:
		protocols = []string{msgpackWebsocketProtocol}
	case serialize.CBOR:
		protocols = []string{cborWebsocketProtocol}
	default:
		return nil, fmt.Errorf("unsupported serialization: %v", serialization)
	}

	dialer := websocket.Dialer{
		Subprotocols:    protocols,
		TLSClientConfig: tlsConfig,
		Proxy:           http.ProxyFromEnvironment,
	}

	var keepAlive time.Duration = 0

	if wsCfg != nil {
		dialer.NetDial = wsCfg.Dial
		if wsCfg.ProxyURL != "" {
			proxyURL, err := url.Parse(wsCfg.ProxyURL)
			if err != nil {
				return nil, err
			}
			dialer.Proxy = http.ProxyURL(proxyURL)
		}
		dialer.Jar = wsCfg.Jar
		dialer.EnableCompression = wsCfg.EnableCompression
		keepAlive = wsCfg.KeepAlive
	}

	conn, rsp, err := dialer.DialContext(ctx, routerURL, nil)
	if err != nil {
		return nil, &WebsocketError{
			Err:      err,
			Response: rsp,
		}
	}

	switch conn.Subprotocol() {
	case jsonWebsocketProtocol:
		payloadType = websocket.TextMessage
		serializer = &serialize.JSONSerializer{}
	case cborWebsocketProtocol:
		payloadType = websocket.BinaryMessage
		serializer = &serialize.CBORSerializer{}
	case msgpackWebsocketProtocol:
		payloadType = websocket.BinaryMessage
		serializer = &serialize.MessagePackSerializer{}
	}

	return NewWebsocketPeer(conn, serializer, payloadType, logger, keepAlive, 0), nil
}

// NewWebsocketPeer creates a websocket peer from an existing websocket
// connection. This is used by clients connecting to the WAMP router, and by
// servers to handle connections from clients.
//
// A non-zero keepAlive value configures a websocket "ping/pong" heartbeat,
// sending websocket "pings" every keepAlive interval. If a "pong" response is
// not received after 2 intervals have elapsed then the websocket is closed.
func NewWebsocketPeer(conn WebsocketConnection, serializer serialize.Serializer, payloadType int, logger stdlog.StdLog, keepAlive time.Duration, outQueueSize int) wamp.Peer { //nolint:lll
	w := &websocketPeer{
		conn:        conn,
		serializer:  serializer,
		payloadType: payloadType,
		keepAlive:   keepAlive,
		closed:      make(chan struct{}),
		flushReq:    make(chan struct{}),
		recvDone:    make(chan struct{}),
		writerDone:  make(chan struct{}),

		// The router will read from this channel and immediately dispatch the
		// message to the broker or dealer. Therefore this channel can be
		// unbuffered.
		rd: make(chan wamp.Message),

		// The channel for messages being written to the websocket should be
		// large enough to prevent blocking while waiting for a slow websocket
		// to send messages. For this reason it may be necessary for these
		// messages to be put into an outbound queue that can grow.
		wr: make(chan wamp.Message, outQueueSize),

		log: logger,
	}
	w.ctxSender, w.cancelSender = context.WithCancel(context.Background())

	// Sending to and receiving from websocket is handled concurrently.
	go w.recvHandler()
	if keepAlive != 0 {
		if keepAlive < time.Second {
			w.log.Println("Warning: very short keepalive (< 1 second)")
		}
		go w.sendHandlerKeepAlive(keepAlive)
	} else {
		go w.sendHandler()
	}

	return w
}

func (w *websocketPeer) Recv() <-chan wamp.Message { return w.rd }

// write sends one frame under a fresh write deadline when the connection
// supports one. Every frame goes through here — a deadline left behind by
// a data frame would otherwise fail a later ping.
func (w *websocketPeer) write(messageType int, data []byte) error {
	return w.writeBy(time.Now().Add(writeTimeout), messageType, data)
}

// writeBy sends one frame under the given write deadline when the
// connection supports one.
func (w *websocketPeer) writeBy(deadline time.Time, messageType int, data []byte) error {
	if wd, ok := w.conn.(writeDeadliner); ok {
		_ = wd.SetWriteDeadline(deadline)
	}
	return w.conn.WriteMessage(messageType, data)
}

func (w *websocketPeer) Send() chan<- wamp.Message { return w.wr }

func (w *websocketPeer) IsLocal() bool { return false }

// Serializer returns the wire serializer ID. Satisfies serialize.Provider
// so the broker fan-out cache can identify the wire format this peer
// expects without per-message type assertion against every concrete
// serializer.
func (w *websocketPeer) Serializer() serialize.Serialization {
	return w.serializer.ID()
}

// encodeOutbound returns the wire bytes for an outbound message.
//
// Hot-path contract: when msg is a *wamp.SharedMessage (broker fan-out
// of an EVENT or INVOCATION across many peers), the broker is the sole
// encoder and MUST have populated the cache for every active serializer
// in the subscription/registration group at fan-out time. A cache miss
// here means the broker contract was violated — panic loudly so the bug
// surfaces immediately, instead of silently falling back to encoding
// (which is what hid an earlier wiring regression).
//
// Per-session control messages (WELCOME, ABORT, GOODBYE, PUBLISHED,
// SUBSCRIBED, UNSUBSCRIBED, REGISTERED, RESULT, ERROR, …) arrive as
// concrete *wamp.<Type> values rather than SharedMessage; they're
// rare relative to fan-out and stay on the per-session encoder path.
func (w *websocketPeer) encodeOutbound(msg wamp.Message) ([]byte, error) {
	if shared, ok := msg.(*wamp.SharedMessage); ok {
		serID := w.serializer.ID()
		b, hit := shared.Cached(int(serID))
		if !hit {
			panic(fmt.Sprintf(
				"wamp.SharedMessage cache miss for serID=%d (msg=%T): "+
					"the broker must pre-encode for every serializer in the "+
					"subscription/registration group before fan-out",
				serID, shared.Inner))
		}
		return b, nil
	}
	if welcome, ok := msg.(*wamp.Welcome); ok {
		if c, ok := w.conn.(*recvLimitConn); ok {
			c.sessionEstablished(welcome.Details)
		}
	}
	return w.serializer.Serialize(msg)
}

// Close closes the websocket peer. Idempotent and safe to call
// concurrently with Send — the wr channel is intentionally NOT
// closed (only sendHandler reads from it and exits cleanly after
// flushing). Senders that may race with Close should use the
// cooperative Send+Done select pattern from wamp.Peer.
//
// Frames already queued when Close is called are still written, up to
// and including a GOODBYE, within one writeTimeout. See flush.
//
// Bare `peer.Send() <- msg` after Close blocks forever rather than
// panicking. Callers that don't use the cooperative pattern must
// ensure their sender goroutines exit before calling Close.
//
// *** Do not call Send after calling Close (without selecting on
// Done()). ***
func (w *websocketPeer) Close() {
	w.closeOnce.Do(func() {
		// Close Done first so Send goroutines selecting on it wake
		// and abandon their writes.
		close(w.closed)

		// Let sendHandler flush the queue and exit. Do not close w.wr —
		// that would race with concurrent Send from external goroutines.
		// Do not cancel the sender either: the router queues GOODBYE
		// right before closing the session, and cancelling discarded it
		// whenever frames were still queued ahead of it.
		close(w.flushReq)
		<-w.writerDone

		closeMsg := websocket.FormatCloseMessage(websocket.CloseNormalClosure, "goodbye")

		// Ignore errors since websocket may have been closed by other
		// side first in response to a goodbye message.
		_ = w.conn.WriteControl(websocket.CloseMessage, closeMsg, time.Now().Add(ctrlTimeout))
		_ = w.conn.Close()

		// Wait for the recvHandler goroutine to exit.
		<-w.recvDone
	})
}

// Done returns a channel that is closed when the peer is closing. It
// is closed before the Send channel, so a goroutine selecting on both
// Send and Done is guaranteed to wake via Done before the runtime
// observes the Send channel as closed.
func (w *websocketPeer) Done() <-chan struct{} { return w.closed }

// sendHandler pulls messages from the write channel, and pushes them to the
// websocket.
func (w *websocketPeer) sendHandler() {
	defer close(w.writerDone)
	defer w.cancelSender()

	pongs := make(chan string, 1) // capacity must be >= 1
	w.conn.SetPingHandler(func(m string) error {
		select {
		case pongs <- m:
		default:
		}
		return nil
	})

	var gate goodbyeGate
sendLoop:
	for {
		select {
		case msg := <-w.wr:
			if w.flushRequested() {
				w.flush(&gate, msg)
				return
			}
			if !gate.allow(msg) {
				continue sendLoop
			}
			b, err := w.encodeOutbound(msg)
			if err != nil {
				w.log.Print(err)
				continue sendLoop
			}

			if err = w.write(w.payloadType, b); err != nil {
				if !wamp.IsGoodbyeAck(msg) {
					w.log.Print(err)
				}
				return
			}
		case m := <-pongs:
			err := w.write(websocket.PongMessage, []byte(m))
			if err != nil {
				w.log.Print(err)
			}
		case <-w.flushReq:
			w.flush(&gate, nil)
			return
		case <-w.ctxSender.Done():
			return
		}
	}
}

// flushRequested reports whether Close has asked the send loop to flush.
// A send loop checks it before writing a frame it took from the queue, so
// that once Close is called every frame goes out under flush's deadline,
// whichever case select happened to pick.
func (w *websocketPeer) flushRequested() bool {
	select {
	case <-w.flushReq:
		return true
	default:
		return false
	}
}

// flush writes the frames that are queued when Close is called, starting
// with first if the send loop already took one, so that a GOODBYE queued
// just before Close reaches the peer. It stops after writing a GOODBYE (the
// gate would drop everything after it anyway), when the queue is empty, on
// a write error, or when the remote end has closed the connection. All
// frames share one deadline of writeTimeout, so a peer that stopped reading
// holds Close for no longer than a single frame write could.
func (w *websocketPeer) flush(gate *goodbyeGate, first wamp.Message) {
	if gate.closed {
		return
	}
	deadline := time.Now().Add(writeTimeout)
	for time.Now().Before(deadline) {
		msg := first
		first = nil
		if msg == nil {
			select {
			case <-w.ctxSender.Done():
				return
			case msg = <-w.wr:
			default:
				return
			}
		}
		if !gate.allow(msg) {
			continue
		}
		b, err := w.encodeOutbound(msg)
		if err != nil {
			w.log.Print(err)
			continue
		}
		if err = w.writeBy(deadline, w.payloadType, b); err != nil {
			if !wamp.IsGoodbyeAck(msg) {
				w.log.Print(err)
			}
			return
		}
		if gate.closed {
			return
		}
	}
}

func (w *websocketPeer) sendHandlerKeepAlive(keepAlive time.Duration) {
	defer close(w.writerDone)
	defer w.cancelSender()

	// readDeadlineExtend refreshes the underlying conn's read deadline.
	// Called from the ping/pong handlers (which run on recvHandler's
	// goroutine via ReadMessage) and from this goroutine on initial
	// setup. If the conn doesn't support deadlines (test mocks etc.)
	// this is a silent no-op and we fall back to pong-counter keepalive.
	rd, _ := w.conn.(readDeadliner)
	readDeadlineExtend := func() {
		if rd == nil {
			return
		}
		_ = rd.SetReadDeadline(time.Now().Add(2 * keepAlive))
	}
	readDeadlineExtend()

	pongs := make(chan string, 1) // capacity must be >= 1
	w.conn.SetPingHandler(func(m string) error {
		// Incoming ping is a sign of life from the peer; refresh the
		// read deadline so a chatty peer keeps the connection open even
		// if our own pings are getting stuck.
		readDeadlineExtend()
		select {
		case pongs <- m:
		default:
		}
		return nil
	})

	var pendingPongs int32
	w.conn.SetPongHandler(func(msg string) error {
		// Pong response is also a sign of life; refresh the deadline.
		readDeadlineExtend()
		// Any response resets counter.
		atomic.StoreInt32(&pendingPongs, 0)
		return nil
	})

	ticker := time.NewTicker(keepAlive)
	defer ticker.Stop()
	pingMsg := []byte("keepalive")

	senderDone := w.ctxSender.Done()
	var gate goodbyeGate
recvLoop:
	for {
		select {
		case msg := <-w.wr:
			if w.flushRequested() {
				w.flush(&gate, msg)
				return
			}
			if !gate.allow(msg) {
				continue recvLoop
			}
			b, err := w.encodeOutbound(msg)
			if err != nil {
				w.log.Print(err)
				continue recvLoop
			}

			if err = w.write(w.payloadType, b); err != nil {
				if !wamp.IsGoodbyeAck(msg) {
					w.log.Print(err)
				}
				return
			}
		case <-ticker.C:
			// If missed 2 responses, close websocket.
			if atomic.LoadInt32(&pendingPongs) >= 2 {
				w.log.Print("peer not responging to pings, closing websocket")
				_ = w.conn.Close()
				return
			}
			// Send websocket ping.
			err := w.write(websocket.PingMessage, pingMsg)
			if err != nil {
				return
			}
			atomic.AddInt32(&pendingPongs, 1)
		case m := <-pongs:
			err := w.write(websocket.PongMessage, []byte(m))
			if err != nil {
				w.log.Print(err)
			}
		case <-w.flushReq:
			w.flush(&gate, nil)
			return
		case <-senderDone:
			return
		}
	}
}

// deserialize decodes a message, unless it is over a limit of the connection.
func (w *websocketPeer) deserialize(b []byte) (wamp.Message, error) {
	if c, ok := w.conn.(*recvLimitConn); ok {
		return c.deserialize(w.serializer, b)
	}
	return w.serializer.Deserialize(b)
}

// recvHandler pulls messages from the websocket and pushes them to the read
// channel.
func (w *websocketPeer) recvHandler() {
	defer close(w.recvDone)
	// When done, close read channel to cause router to remove session if not
	// already removed.
	defer close(w.rd)
	defer w.conn.Close() //nolint:errcheck
	for {
		msgType, b, err := w.conn.ReadMessage()
		var msg wamp.Message
		var decodeErr error
		if err == nil && msgType != websocket.CloseMessage {
			msg, decodeErr = w.deserialize(b)
			if errors.As(decodeErr, new(RecvLimitError)) {
				// Refused, like a message that is too large to be read.
				err = decodeErr
			}
		}
		if err != nil {
			select {
			case <-w.closed:
				// Peer was closed explicitly. sendHandler should have already
				// been told to exit.
			default:
				// Peer received control message to close. Cause sendHandler to
				// exit without closing the write channel (in case writes still
				// happening) and discard any queued messages.
				w.cancelSender()
				// Close the connection BEFORE waiting for the writer. If
				// sendHandler is currently blocked inside WriteMessage —
				// because the kernel-side send buffer is full and the peer
				// has stopped reading, or the network has gone half-broken
				// — it cannot react to ctxSender.Done() until the in-flight
				// WriteMessage call returns. Closing the conn forces that
				// call to return immediately, so writerDone actually fires.
				// Without this, a slow/stuck remote peer can deadlock both
				// the recv and send goroutines indefinitely. See
				// gammazero/nexus#242. The deferred conn.Close() above is
				// redundant here but kept for the err==nil-but-CloseMessage
				// exit path below; double-close is a no-op.
				_ = w.conn.Close()
				// Wait for writer to exit before closing websocket.
				<-w.writerDone
			}
			// The error is only one of these errors. It is generally not
			// helpful to log this, so keeping this commented out. websocket:
			// close sent websocket: close 1000 (normal): goodbye read tcp
			// addr:port->addr:port: use of closed network connection
			//w.log.Print(err)
			return
		}

		if msgType == websocket.CloseMessage {
			return
		}

		if decodeErr != nil {
			// TODO: something more than merely logging?
			w.log.Println("Cannot deserialize peer message:", decodeErr)
			continue
		}
		// It is OK for the router to block a client since routing should be
		// very quick compared to the time to transfer a message over
		// websocket, and a blocked client will not block other clients.
		//
		// Need to wake up on w.closed so this goroutine can exit in the case
		// that messages are not being read from the peer and prevent this
		// write from completing.
		select {
		case w.rd <- msg:
		case <-w.closed:
			// If closed, try for one second to send the last message and then
			// exit recvHandler.
			timer := time.NewTimer(time.Second)
			select {
			case w.rd <- msg:
			case <-timer.C:
			}
			timer.Stop()
			return
		}
	}
}
