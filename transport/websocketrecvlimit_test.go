package transport_test

import (
	"bytes"
	"compress/flate"
	"encoding/binary"
	"errors"
	"io"
	"log"
	"math"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/require"

	"github.com/ironflock/nexus/v3/stdlog"
	"github.com/ironflock/nexus/v3/transport"
	"github.com/ironflock/nexus/v3/transport/serialize"
	"github.com/ironflock/nexus/v3/wamp"
)

type readResult struct {
	size int
	err  error
}

// limitedServer accepts one websocket connection, reads messages from it with
// the given limits and reports each read. It returns a connected client.
func limitedServer(t *testing.T, recvLimit, handshakeLimit int) (client *websocket.Conn, reads chan readResult, exceeded chan int) { //nolint:lll
	t.Helper()
	reads = make(chan readResult, 16)
	exceeded = make(chan int, 16)
	upgrader := websocket.Upgrader{EnableCompression: true}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()
		limited := transport.LimitWebsocketRecv(conn, transport.RecvLimitConfig{
			Limits:          transport.RecvLimits{Bytes: recvLimit},
			HandshakeLimits: transport.RecvLimits{Bytes: handshakeLimit},
			Exceeded:        func(err transport.RecvLimitError) { exceeded <- err.Limit },
		})
		for {
			_, b, err := limited.ReadMessage()
			reads <- readResult{len(b), err}
			if err != nil {
				return
			}
		}
	}))
	t.Cleanup(srv.Close)

	dialer := websocket.Dialer{EnableCompression: true}
	client, rsp, err := dialer.Dial("ws"+strings.TrimPrefix(srv.URL, "http"), nil)
	require.NoError(t, err)
	_ = rsp.Body.Close()
	t.Cleanup(func() { client.Close() })
	return client, reads, exceeded
}

func nextRead(t *testing.T, reads chan readResult) readResult {
	t.Helper()
	select {
	case r := <-reads:
		return r
	case <-time.After(10 * time.Second):
		require.FailNow(t, "server did not finish reading")
		return readResult{}
	}
}

// requireTooBig checks that the server closed with 1009 (message too big), and
// closes the client as a client does after that.
func requireTooBig(t *testing.T, client *websocket.Conn) {
	t.Helper()
	_ = client.SetReadDeadline(time.Now().Add(10 * time.Second))
	_, _, err := client.ReadMessage()
	require.True(t, websocket.IsCloseError(err, websocket.CloseMessageTooBig), "got: %v", err)
	client.Close()
}

func TestWSRecvLimit(t *testing.T) {
	const limit = 1000
	for _, tt := range []struct {
		name     string
		size     int
		compress bool
		fragment bool
		over     bool
	}{
		{name: "at the limit", size: limit},
		{name: "at the limit in fragments", size: limit, fragment: true},
		{name: "at the limit compressed", size: limit, compress: true},
		{name: "over the limit", size: limit + 1, over: true},
		{name: "over the limit in fragments", size: limit + 1, fragment: true, over: true},
		// These are a few bytes on the wire.
		{name: "over the limit compressed", size: limit + 1, compress: true, over: true},
		{name: "far over the limit compressed", size: 1000 * limit, compress: true, over: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			client, reads, exceeded := limitedServer(t, limit, 0)
			client.EnableWriteCompression(tt.compress)
			msg := bytes.Repeat([]byte{'x'}, tt.size)
			if tt.fragment {
				// A write above the client's buffer size goes out as a frame
				// of its own.
				w, err := client.NextWriter(websocket.BinaryMessage)
				require.NoError(t, err)
				for len(msg) > 0 {
					n := min(len(msg), 100)
					_, err = w.Write(msg[:n])
					require.NoError(t, err)
					msg = msg[n:]
				}
				require.NoError(t, w.Close())
			} else {
				require.NoError(t, client.WriteMessage(websocket.BinaryMessage, msg))
			}

			if !tt.over {
				got := nextRead(t, reads)
				require.NoError(t, got.err)
				require.Equal(t, tt.size, got.size)
				require.Empty(t, exceeded)
				return
			}
			requireTooBig(t, client)
			require.Equal(t, limit, <-exceeded)
			got := nextRead(t, reads)
			require.Zero(t, got.size)
			require.ErrorIs(t, got.err, websocket.ErrReadLimit)
		})
	}
}

func TestWSRecvLimitUnset(t *testing.T) {
	for _, recvLimit := range []int{0, -1, math.MaxInt} {
		client, reads, _ := limitedServer(t, recvLimit, 0)
		require.NoError(t, client.WriteMessage(websocket.BinaryMessage, make([]byte, 1<<20)))
		got := nextRead(t, reads)
		require.NoError(t, got.err)
		require.Equal(t, 1<<20, got.size)
	}
}

// The smaller of the two limits applies during the handshake.
func TestWSRecvHandshakeLimit(t *testing.T) {
	for _, tt := range []struct {
		name                             string
		recvLimit, handshakeLimit, limit int
	}{
		{"handshake limit smaller", 1000, 100, 100},
		{"handshake limit larger", 100, 1000, 100},
		{"handshake limit only", 0, 100, 100},
	} {
		t.Run(tt.name, func(t *testing.T) {
			client, reads, exceeded := limitedServer(t, tt.recvLimit, tt.handshakeLimit)
			require.NoError(t, client.WriteMessage(websocket.BinaryMessage, make([]byte, tt.limit)))
			require.NoError(t, nextRead(t, reads).err)
			require.NoError(t, client.WriteMessage(websocket.BinaryMessage, make([]byte, tt.limit+1)))
			requireTooBig(t, client)
			require.Equal(t, tt.limit, <-exceeded)
			require.ErrorIs(t, nextRead(t, reads).err, websocket.ErrReadLimit)
		})
	}
}

// clientFrame returns a final, masked binary frame as a client sends it. The
// mask is zero, so the payload is unchanged. declared is the length in the
// header.
func clientFrame(payload []byte, declared uint64, compressed bool) []byte {
	b := []byte{0x80 | websocket.BinaryMessage, 0x80 | 127}
	if compressed {
		b[0] |= 0x40 // RSV1, permessage-deflate
	}
	b = binary.BigEndian.AppendUint64(b, declared)
	b = append(b, 0, 0, 0, 0)
	return append(b, payload...)
}

// The length in the frame header is enough to refuse a message. The payload
// is never sent here, so the server cannot have waited for it.
func TestWSRecvLimitRefusesByHeader(t *testing.T) {
	client, reads, _ := limitedServer(t, 1000, 0)
	_, err := client.NetConn().Write(clientFrame(nil, 1<<40, false))
	require.NoError(t, err)
	requireTooBig(t, client)
	require.ErrorIs(t, nextRead(t, reads).err, websocket.ErrReadLimit)
}

// A length that cannot be right gets the same answer, with and without a limit.
func TestWSRecvLimitLengthOutOfRange(t *testing.T) {
	first := clientFrame([]byte("abc"), 3, false)
	first[0] &^= 0x80 // more frames follow
	next := clientFrame(nil, math.MaxInt64, false)
	next[0] = 0x80 // the last frame of the message
	for _, tt := range []struct {
		name   string
		frames []byte
	}{
		{"top bit set", clientFrame(nil, 1<<63, false)},
		{"sum too large", append(first, next...)},
	} {
		t.Run(tt.name, func(t *testing.T) {
			client, reads, exceeded := limitedServer(t, 1000, 0)
			_, err := client.NetConn().Write(tt.frames)
			require.NoError(t, err)
			requireTooBig(t, client)
			require.Equal(t, 1000, <-exceeded)
			require.ErrorIs(t, nextRead(t, reads).err, websocket.ErrReadLimit)

			client, _, exceeded = limitedServer(t, 0, 0)
			_, err = client.NetConn().Write(tt.frames)
			require.NoError(t, err)
			requireTooBig(t, client)
			require.Equal(t, math.MaxInt, <-exceeded)
		})
	}
}

// The server drops what a refused client sends for a short time only, also if
// the client goes on and never closes the connection.
func TestWSRecvLimitStopsReading(t *testing.T) {
	t.Parallel()
	client, reads, exceeded := limitedServer(t, 1000, 0)
	_, err := client.NetConn().Write(clientFrame(nil, 1<<40, false))
	require.NoError(t, err)
	<-exceeded
	start := time.Now()
	stop := time.After(15 * time.Second)
	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case got := <-reads:
			require.ErrorIs(t, got.err, websocket.ErrReadLimit)
			require.Greater(t, time.Since(start), time.Second)
			return
		case <-ticker.C:
			_, _ = client.NetConn().Write(make([]byte, 1000))
		case <-stop:
			require.FailNow(t, "server still reads from a client that it refused")
		}
	}
}

// A message that expands to far more than the limit is not expanded into
// memory.
func TestWSRecvLimitBoundsExpandedMemory(t *testing.T) {
	const limit, expanded = 64 << 10, 32 << 20
	var z bytes.Buffer
	fw, err := flate.NewWriter(&z, flate.BestCompression)
	require.NoError(t, err)
	zeros := make([]byte, 1<<20)
	for range expanded / len(zeros) {
		_, err = fw.Write(zeros)
		require.NoError(t, err)
	}
	require.NoError(t, fw.Flush())
	payload := bytes.TrimSuffix(z.Bytes(), []byte{0, 0, 0xff, 0xff})
	require.Less(t, len(payload), limit, "the message must be under the limit on the wire")

	client, reads, _ := limitedServer(t, limit, 0)
	frame := clientFrame(payload, uint64(len(payload)), true)

	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	_, err = client.NetConn().Write(frame)
	require.NoError(t, err)
	requireTooBig(t, client)
	runtime.ReadMemStats(&after)
	require.ErrorIs(t, nextRead(t, reads).err, websocket.ErrReadLimit)
	require.Less(t, after.TotalAlloc-before.TotalAlloc, uint64(expanded/8))
}

// The client reads the close code even though it was still sending when the
// server refused the message.
func TestWSRecvLimitCloseCodeWhileSending(t *testing.T) {
	client, _, _ := limitedServer(t, 1000, 0)
	client.EnableWriteCompression(false)
	err := client.WriteMessage(websocket.BinaryMessage, make([]byte, 32<<20))
	if !errors.Is(err, websocket.ErrCloseSent) {
		require.NoError(t, err)
	}
	requireTooBig(t, client)
}

// limitedPeer accepts one websocket connection with cfg as a peer with the
// given serializer. It returns a connected client and the peer.
func limitedPeer(t *testing.T, cfg transport.RecvLimitConfig, s serialize.Serializer) (*websocket.Conn, wamp.Peer) {
	t.Helper()
	var logger stdlog.StdLog = log.New(io.Discard, "", 0)
	peers := make(chan wamp.Peer, 1)
	upgrader := websocket.Upgrader{EnableCompression: true}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		limited := transport.LimitWebsocketRecv(conn, cfg)
		peers <- transport.NewWebsocketPeer(limited, s, websocket.BinaryMessage, logger, 0, 1)
	}))
	t.Cleanup(srv.Close)
	dialer := websocket.Dialer{EnableCompression: true}
	client, rsp, err := dialer.Dial("ws"+strings.TrimPrefix(srv.URL, "http"), nil)
	require.NoError(t, err)
	_ = rsp.Body.Close()
	t.Cleanup(func() { client.Close() })
	peer := <-peers
	t.Cleanup(peer.Close)
	return client, peer
}

// eventWithValues returns an EVENT that has n values.
func eventWithValues(n int) *wamp.Event {
	args := make(wamp.List, n-6) // the event, its type, two IDs, details, args
	for i := range args {
		args[i] = wamp.Dict{}
	}
	return &wamp.Event{Subscription: 1, Publication: 2, Details: wamp.Dict{}, Arguments: args}
}

// The limits change when the peer sends WELCOME, and only then. The ones for
// the session depend on its details.
func TestWSRecvLimitSession(t *testing.T) {
	const handshake, guest, session = 50, 100, 200
	for _, s := range []serialize.Serializer{
		&serialize.JSONSerializer{}, &serialize.MessagePackSerializer{}, &serialize.CBORSerializer{},
	} {
		for i := range 4 {
			compress, byValues := i&1 != 0, i&2 != 0
			for _, tt := range []struct {
				name  string
				sent  wamp.Message
				limit int
			}{
				{"nothing sent", nil, handshake},
				{"CHALLENGE sent", &wamp.Challenge{AuthMethod: "ticket", Extra: wamp.Dict{}}, handshake},
				{"WELCOME sent", &wamp.Welcome{ID: 1, Details: wamp.Dict{"authrole": "user"}}, session},
				{"WELCOME sent to guest", &wamp.Welcome{ID: 1, Details: wamp.Dict{"authrole": "guest"}}, guest},
			} {
				name := map[serialize.Serialization]string{
					serialize.JSON: "json", serialize.MSGPACK: "msgpack", serialize.CBOR: "cbor",
				}[s.ID()] + "/" + tt.name
				if compress {
					name += "/compressed"
				}
				if byValues {
					name += "/values"
				}
				t.Run(name, func(t *testing.T) {
					exceeded := make(chan transport.RecvLimitError, 1)
					client, peer := limitedPeer(t, transport.RecvLimitConfig{
						Limits:          transport.RecvLimits{Bytes: 100 * session, Values: session},
						HandshakeLimits: transport.RecvLimits{Bytes: 100 * handshake, Values: handshake},
						SessionLimits: func(welcome wamp.Dict) transport.RecvLimits {
							if welcome["authrole"] == "guest" {
								return transport.RecvLimits{Bytes: 100 * guest, Values: guest}
							}
							// More than Limits changes nothing.
							return transport.RecvLimits{Bytes: 1000 * session, Values: 10 * session}
						},
						Exceeded: func(err transport.RecvLimitError) { exceeded <- err },
					}, s)
					client.EnableWriteCompression(compress)
					if tt.sent != nil {
						peer.Send() <- tt.sent
						_, _, err := client.ReadMessage()
						require.NoError(t, err)
					}
					send := func(msg wamp.Message) {
						b, err := s.Serialize(msg)
						require.NoError(t, err)
						require.NoError(t, client.WriteMessage(websocket.BinaryMessage, b))
					}
					send(eventWithValues(tt.limit))
					require.Len(t, (<-peer.Recv()).(*wamp.Event).Arguments, tt.limit-6)

					want := transport.RecvLimitError{Limit: tt.limit, Values: true}
					if byValues {
						send(eventWithValues(tt.limit + 1))
					} else {
						want = transport.RecvLimitError{Limit: 100 * tt.limit}
						send(&wamp.Event{Details: wamp.Dict{}, Arguments: wamp.List{strings.Repeat("x", 100*tt.limit)}})
					}
					requireTooBig(t, client)
					require.Equal(t, want, <-exceeded)
					_, open := <-peer.Recv()
					require.False(t, open, "the message was delivered")
				})
			}
		}
	}
}

// A message with a value that the decoder cannot read is dropped, as without
// limits, and the connection stays.
func TestWSRecvLimitMalformed(t *testing.T) {
	s := &serialize.JSONSerializer{}
	client, peer := limitedPeer(t, transport.RecvLimitConfig{Limits: transport.RecvLimits{Values: 10}}, s)
	require.NoError(t, client.WriteMessage(websocket.TextMessage, []byte(`[36, 1, 2, {}, [      ?]]`)))
	b, err := s.Serialize(eventWithValues(10))
	require.NoError(t, err)
	require.NoError(t, client.WriteMessage(websocket.TextMessage, b))
	require.IsType(t, &wamp.Event{}, <-peer.Recv())
}
