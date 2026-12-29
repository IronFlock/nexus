package test_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/ironflock/nexus/v3/client"
	"github.com/ironflock/nexus/v3/wamp"
)

// TestCallTraceReachesOnlyTheCallee sends the trace option over the transport
// and serializer under test. The callee finds it in the INVOCATION details.
// It reaches nobody through a PUBLISH, and a callee cannot send one back to
// the caller through its YIELD.
func TestCallTraceReachesOnlyTheCallee(t *testing.T) {
	checkGoLeaks(t)

	callee := connectClient(t)
	caller := connectClient(t)

	trace := wamp.Dict{"conversation_id": "c-1", "agent": "helper", "account_id": "a-1"}
	options := func() wamp.Dict {
		return wamp.Dict{wamp.OptTrace: trace, "x_other": trace, wamp.OptAcknowledge: true}
	}

	const procName = "nexus.test.trace.call"
	invocations := make(chan wamp.Dict, 1)
	require.NoError(t, callee.Register(procName, func(_ context.Context, inv *wamp.Invocation) client.InvokeResult {
		invocations <- inv.Details
		return client.InvokeResult{Options: options()}
	}, nil))

	result, err := caller.Call(context.Background(), procName, options(), nil, nil, nil)
	require.NoError(t, err)
	require.NotContains(t, result.Details, wamp.OptTrace)

	details := <-invocations
	got, ok := wamp.AsDict(details[wamp.OptTrace])
	require.True(t, ok, "the trace is not a dictionary: %#v", details[wamp.OptTrace])
	require.Equal(t, trace, got)
	require.NotContains(t, details, "x_other")

	const topic = "nexus.test.trace.publish"
	events := make(chan wamp.Dict, 1)
	require.NoError(t, callee.Subscribe(topic, func(ev *wamp.Event) { events <- ev.Details }, nil))
	require.NoError(t, caller.Publish(topic, options(), nil, nil))
	select {
	case details := <-events:
		require.NotContains(t, details, wamp.OptTrace)
	case <-time.After(clientResponseTimeout):
		t.Fatal("no EVENT received")
	}
}
