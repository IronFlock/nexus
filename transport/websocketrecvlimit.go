package transport

import (
	"errors"
	"fmt"
	"io"
	"math"
	"sync/atomic"
	"time"

	"github.com/gorilla/websocket"

	"github.com/ironflock/nexus/v3/transport/serialize"
	"github.com/ironflock/nexus/v3/wamp"
)

// RecvLimits are limits for each message received on a connection. A limit that
// is <= 0 does not apply.
type RecvLimits struct {
	// Bytes is the maximum size of a message. For a compressed message this
	// applies to the bytes on the wire and to the expanded message.
	Bytes int

	// Values is the maximum number of values in a message: everything in it
	// that is decoded, see serialize.LimitedDeserializer. A small message can
	// have so many values that it takes many times its size in memory once it
	// is decoded. They are counted before that. This limit needs a Serializer
	// that is a serialize.LimitedDeserializer, as those of this module are.
	Values int
}

// and returns the smaller one of each limit.
func (l RecvLimits) and(other RecvLimits) RecvLimits {
	smaller := func(a, b int) int {
		if a <= 0 || b > 0 && b < a {
			return max(b, 0)
		}
		return a
	}
	return RecvLimits{Bytes: smaller(l.Bytes, other.Bytes), Values: smaller(l.Values, other.Values)}
}

// RecvLimitError says which limit a received message was over.
type RecvLimitError struct {
	// Limit is the limit: a number of values if Values is true, else of bytes.
	Limit  int
	Values bool
}

func (e RecvLimitError) Error() string {
	if e.Values {
		return fmt.Sprintf("message has more than %d values", e.Limit)
	}
	return fmt.Sprintf("message is larger than %d bytes", e.Limit)
}

// RecvLimitConfig is the configuration of LimitWebsocketRecv.
type RecvLimitConfig struct {
	// Limits apply to every message.
	Limits RecvLimits

	// HandshakeLimits apply as well until the peer sends WELCOME. Before that a
	// client has only HELLO and AUTHENTICATE to send. Where both set a limit,
	// the smaller one counts.
	HandshakeLimits RecvLimits

	// SessionLimits, if set, is called when the peer sends WELCOME, with the
	// details of that message, such as authrole. The limits that it returns
	// apply as well from then on. Where both set a limit, the smaller one
	// counts. It must not change or keep the details.
	SessionLimits func(welcome wamp.Dict) RecvLimits

	// Exceeded, if set, is called when a message is refused. It is called at
	// most once, from the goroutine that reads the connection.
	Exceeded func(err RecvLimitError)
}

// recvLimitConn is a websocket connection that refuses messages above a limit.
// See LimitWebsocketRecv.
type recvLimitConn struct {
	*websocket.Conn
	cfg RecvLimitConfig

	// limits are the limits in force.
	limits atomic.Pointer[RecvLimits]
	// msgLimits are the ones for the message that ReadMessage returned last.
	msgLimits RecvLimits
}

// LimitWebsocketRecv returns conn with limits on the messages read from it.
// Pass the result to NewWebsocketPeer.
//
// A message over a limit is refused before it is decoded, and not more of it
// than the limit in bytes is kept in memory. The remote end gets close code 1009
// (message too big), and the connection is closed.
func LimitWebsocketRecv(conn *websocket.Conn, cfg RecvLimitConfig) WebsocketConnection {
	c := &recvLimitConn{Conn: conn, cfg: cfg}
	c.setLimits(cfg.HandshakeLimits)
	// Refuses a message by its frame headers, before any of it is read. This
	// limit cannot be changed while another goroutine reads, so it is the
	// largest one from the start. ReadMessage applies the limit in force.
	conn.SetReadLimit(int64(max(cfg.Limits.Bytes, 0)))
	return c
}

// setLimits puts limits in force, together with the ones for every message.
func (c *recvLimitConn) setLimits(limits RecvLimits) {
	limits = c.cfg.Limits.and(limits)
	c.limits.Store(&limits)
}

// sessionEstablished puts the limits for an established session in force. The
// peer calls it before it writes WELCOME, so the limits are in place before the
// client can know that it may send larger messages.
func (c *recvLimitConn) sessionEstablished(welcome wamp.Dict) {
	var limits RecvLimits
	if c.cfg.SessionLimits != nil {
		limits = c.cfg.SessionLimits(welcome)
	}
	c.setLimits(limits)
}

// ReadMessage reads the next message, up to the limit in force. It returns
// websocket.ErrReadLimit if the message is larger.
func (c *recvLimitConn) ReadMessage() (int, []byte, error) {
	msgType, r, err := c.NextReader()
	// Read the limits after the message has begun to arrive, see
	// sessionEstablished.
	c.msgLimits = *c.limits.Load()
	limit := int64(c.msgLimits.Bytes)
	if err != nil {
		return msgType, nil, c.checkLimitErr(err)
	}
	if limit != 0 {
		// NextReader and the connection's own limit only count bytes on the
		// wire. Reading through a LimitReader bounds what a compressed message
		// expands to as well. One byte more shows that there is more.
		r = io.LimitReader(r, min(limit, math.MaxInt64-1)+1)
	}
	b, err := io.ReadAll(r)
	if err != nil {
		return msgType, nil, c.checkLimitErr(err)
	}
	if limit != 0 && int64(len(b)) > limit {
		return msgType, nil, c.checkLimitErr(websocket.ErrReadLimit)
	}
	return msgType, b, nil
}

// deserialize decodes the message that ReadMessage returned last. If it has
// too many values, then it is refused like one that is too large, and the error
// is a RecvLimitError.
func (c *recvLimitConn) deserialize(s serialize.Serializer, b []byte) (wamp.Message, error) {
	limited, ok := s.(serialize.LimitedDeserializer)
	if !ok || c.msgLimits.Values == 0 {
		return s.Deserialize(b)
	}
	msg, err := limited.DeserializeLimit(b, c.msgLimits.Values)
	if errors.Is(err, serialize.ErrTooManyValues) {
		limitErr := RecvLimitError{Limit: c.msgLimits.Values, Values: true}
		c.refuse(limitErr)
		return nil, limitErr
	}
	return msg, err
}

// checkLimitErr returns err. If err says that a message was too large, it
// refuses the message first.
func (c *recvLimitConn) checkLimitErr(err error) error {
	if errors.Is(err, websocket.ErrReadLimit) {
		limit := c.msgLimits.Bytes
		if limit == 0 {
			// The frame headers added up to more than can be counted.
			limit = math.MaxInt
		}
		c.refuse(RecvLimitError{Limit: limit})
	}
	return err
}

// refuse sends the close frame for a message over a limit, reports the message,
// and gives the remote end a moment to read the close frame.
func (c *recvLimitConn) refuse(limitErr RecvLimitError) {
	// The connection has sent the close frame itself if the frame headers added
	// up to more than its limit, and then this sends nothing. It has not if the
	// length in a header was out of range.
	_ = c.WriteControl(websocket.CloseMessage,
		websocket.FormatCloseMessage(websocket.CloseMessageTooBig, ""),
		time.Now().Add(ctrlTimeout))
	if c.cfg.Exceeded != nil {
		c.cfg.Exceeded(limitErr)
	}
	// Closing a TCP connection that has unread data resets it, and the remote
	// end, still sending its message, would see the reset instead of the close
	// code. So say that nothing more follows the close frame, then read and
	// drop what arrives until the remote end closes, for a short time only.
	conn := c.NetConn()
	if cw, ok := conn.(interface{ CloseWrite() error }); ok {
		_ = cw.CloseWrite()
	}
	_ = conn.SetReadDeadline(time.Now().Add(ctrlTimeout))
	_, _ = io.Copy(io.Discard, conn)
}
