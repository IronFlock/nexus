package transport_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// TestRawSocketReservedFrameType verifies that a frame with a type that the
// rawsocket transport reserves (3 to 7) ends the connection, and that nothing
// is handed to the router for it.
func TestRawSocketReservedFrameType(t *testing.T) {
	for frameType := byte(3); frameType < 8; frameType++ {
		client, peer := newPipedRawSocket(t, 4)
		t.Cleanup(peer.Close)
		writeFrame(t, client, frameType, nil)

		select {
		case msg, ok := <-peer.Recv():
			require.False(t, ok, "frame type %d: got message %v", frameType, msg)
		case <-time.After(time.Second):
			require.FailNow(t, "connection still open", "frame type %d", frameType)
		}
	}
}
