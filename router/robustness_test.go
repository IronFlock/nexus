package router //nolint:testpackage

import (
	"fmt"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/ironflock/nexus/v3/stdlog"
	"github.com/ironflock/nexus/v3/transport"
	"github.com/ironflock/nexus/v3/wamp"
)

// fullClient attaches a client that announces all roles with the features that
// these tests use.
func fullClient(t *testing.T, r Router, realm wamp.URI) *wamp.Session {
	t.Helper()
	features := wamp.Dict{"features": wamp.Dict{
		wamp.FeaturePayloadPassthruMode: true,
		wamp.FeatureProgCallInvocations: true,
		wamp.FeatureProgCallResults:     true,
		wamp.FeatureCallCanceling:       true,
	}}
	client, server := transport.LinkedPeers()
	t.Cleanup(client.Close)
	go func() {
		client.Send() <- &wamp.Hello{Realm: realm, Details: wamp.Dict{
			"roles": wamp.Dict{
				wamp.RolePublisher:  features,
				wamp.RoleSubscriber: features,
				wamp.RoleCaller:     features,
				wamp.RoleCallee:     features,
			},
		}}
	}()
	require.NoError(t, r.Attach(server))
	welcome := recvAs[*wamp.Welcome](t, client)
	return &wamp.Session{Peer: client, ID: welcome.ID, Details: welcome.Details}
}

// recvAs receives the next message and requires that it has the type T.
func recvAs[T wamp.Message](t *testing.T, peer wamp.Peer) T {
	t.Helper()
	msg, err := wamp.RecvTimeout(peer, time.Second)
	require.NoError(t, err)
	typed, ok := msg.(T)
	require.True(t, ok, "unexpected %s: %+v", msg.MessageType(), msg)
	return typed
}

// requireRouterWorks requires that the realm still accepts a client and
// answers its call.
func requireRouterWorks(t *testing.T, r Router, realm wamp.URI) {
	t.Helper()
	client := fullClient(t, r, realm)
	client.Send() <- &wamp.Call{Request: 1, Procedure: wamp.MetaProcSessionCount}
	recvAs[*wamp.Result](t, client)
}

// TestPPTOptionTypes verifies that a payload passthru option that is not a
// string fails only the message that has it, and that null means not set.
func TestPPTOptionTypes(t *testing.T) {
	values := map[string]any{
		"number":     7,
		"list":       wamp.List{"a"},
		"dictionary": wamp.Dict{"a": "b"},
		"null":       nil,
	}
	for _, option := range []string{wamp.OptPPTSerializer, wamp.OptPPTCipher, wamp.OptPPTKeyId} {
		for name, value := range values {
			// A local peer hands over the dictionary itself, so each message gets
			// its own.
			bad := func() wamp.Dict { return wamp.Dict{wamp.OptPPTScheme: "x_custom", option: value} }
			good := func() wamp.Dict { return wamp.Dict{wamp.OptPPTScheme: "x_custom", option: "abc"} }

			t.Run(fmt.Sprintf("publish/%s/%s", option, name), func(t *testing.T) {
				r := newTestRouter(t)
				sub := fullClient(t, r, testRealm)
				sub.Send() <- &wamp.Subscribe{Request: 1, Topic: testTopic}
				recvAs[*wamp.Subscribed](t, sub)
				pub := fullClient(t, r, testRealm)

				// Without acknowledge there is no answer.
				pub.Send() <- &wamp.Publish{Request: 1, Topic: testTopic, Options: bad(), Arguments: wamp.List{"first"}}
				if value == nil {
					event := recvAs[*wamp.Event](t, sub)
					require.Equal(t, wamp.Dict{wamp.OptPPTScheme: "x_custom"}, event.Details)
				}

				pub.Send() <- &wamp.Publish{Request: 2, Topic: testTopic, Arguments: wamp.List{"second"},
					Options: wamp.SetOption(bad(), wamp.OptAcknowledge, true)}
				if value == nil {
					recvAs[*wamp.Published](t, pub)
					recvAs[*wamp.Event](t, sub)
				} else {
					errMsg := recvAs[*wamp.Error](t, pub)
					require.Equal(t, wamp.PUBLISH, errMsg.Type)
					require.Equal(t, wamp.ID(2), errMsg.Request)
					require.Equal(t, wamp.ErrInvalidArgument, errMsg.Error)
				}

				// The session goes on, and nothing of the first two arrived.
				pub.Send() <- &wamp.Publish{Request: 3, Topic: testTopic, Options: good(), Arguments: wamp.List{"third"}}
				event := recvAs[*wamp.Event](t, sub)
				require.Equal(t, wamp.List{"third"}, event.Arguments)
				require.Equal(t, good(), event.Details)
			})

			t.Run(fmt.Sprintf("call/%s/%s", option, name), func(t *testing.T) {
				r := newTestRouter(t)
				callee := fullClient(t, r, testRealm)
				callee.Send() <- &wamp.Register{Request: 1, Procedure: testProcedure}
				recvAs[*wamp.Registered](t, callee)
				caller := fullClient(t, r, testRealm)

				caller.Send() <- &wamp.Call{Request: 1, Procedure: testProcedure, Options: bad(), Arguments: wamp.List{"first"}}
				if value == nil {
					inv := recvAs[*wamp.Invocation](t, callee)
					require.Equal(t, "x_custom", inv.Details[wamp.OptPPTScheme])
					require.NotContains(t, inv.Details, option)
				} else {
					errMsg := recvAs[*wamp.Error](t, caller)
					require.Equal(t, wamp.CALL, errMsg.Type)
					require.Equal(t, wamp.ID(1), errMsg.Request)
					require.Equal(t, wamp.ErrInvalidArgument, errMsg.Error)
				}

				caller.Send() <- &wamp.Call{Request: 2, Procedure: testProcedure, Options: good(), Arguments: wamp.List{"second"}}
				inv := recvAs[*wamp.Invocation](t, callee)
				require.Equal(t, wamp.List{"second"}, inv.Arguments)
				require.Equal(t, "abc", inv.Details[option])
			})

			for _, progress := range []bool{false, true} {
				t.Run(fmt.Sprintf("yield/%s/%s/progress=%t", option, name, progress), func(t *testing.T) {
					r := newTestRouter(t)
					callee := fullClient(t, r, testRealm)
					callee.Send() <- &wamp.Register{Request: 1, Procedure: testProcedure}
					recvAs[*wamp.Registered](t, callee)
					caller := fullClient(t, r, testRealm)

					caller.Send() <- &wamp.Call{Request: 1, Procedure: testProcedure,
						Options: wamp.Dict{wamp.OptReceiveProgress: progress}}
					inv := recvAs[*wamp.Invocation](t, callee)
					callee.Send() <- &wamp.Yield{Request: inv.Request, Options: wamp.SetOption(bad(), wamp.OptProgress, progress)}
					if value == nil {
						res := recvAs[*wamp.Result](t, caller)
						require.Equal(t, "x_custom", res.Details[wamp.OptPPTScheme])
						require.NotContains(t, res.Details, option)
					} else {
						// The caller must not wait for a result that cannot come.
						errMsg := recvAs[*wamp.Error](t, caller)
						require.Equal(t, wamp.CALL, errMsg.Type)
						require.Equal(t, wamp.ID(1), errMsg.Request)
						require.Equal(t, wamp.ErrInvalidArgument, errMsg.Error)
					}

					caller.Send() <- &wamp.Call{Request: 2, Procedure: testProcedure}
					inv = recvAs[*wamp.Invocation](t, callee)
					callee.Send() <- &wamp.Yield{Request: inv.Request, Options: good()}
					res := recvAs[*wamp.Result](t, caller)
					require.Equal(t, wamp.ID(2), res.Request)
					require.Equal(t, good(), res.Details)
				})
			}
		}
	}
}

// TestUnknownInvokePolicy verifies that a registration with an invocation
// policy that the dealer does not know has one callee, like "single".
func TestUnknownInvokePolicy(t *testing.T) {
	r := newTestRouter(t)
	callee := fullClient(t, r, testRealm)
	other := fullClient(t, r, testRealm)
	caller := fullClient(t, r, testRealm)
	options := wamp.Dict{wamp.OptInvoke: "custom"}

	callee.Send() <- &wamp.Register{Request: 1, Procedure: testProcedure, Options: options}
	recvAs[*wamp.Registered](t, callee)
	for i, sess := range []*wamp.Session{callee, other} {
		req := wamp.ID(2 + i)
		sess.Send() <- &wamp.Register{Request: req, Procedure: testProcedure, Options: options}
		errMsg := recvAs[*wamp.Error](t, sess)
		require.Equal(t, req, errMsg.Request)
		require.Equal(t, wamp.ErrProcedureAlreadyExists, errMsg.Error)
	}
	caller.Send() <- &wamp.Call{Request: 1, Procedure: testProcedure}
	recvAs[*wamp.Invocation](t, callee)

	// It can be taken over like a single registration.
	other.Send() <- &wamp.Register{Request: 4, Procedure: testProcedure,
		Options: wamp.Dict{wamp.OptInvoke: "custom", wamp.OptForceReregister: true}}
	recvAs[*wamp.Registered](t, other)
	recvAs[*wamp.Unregistered](t, callee)
	caller.Send() <- &wamp.Call{Request: 2, Procedure: testProcedure}
	recvAs[*wamp.Invocation](t, other)
}

// TestTestamentPPT verifies that a testament cannot ask for the payload
// passthru mode, which the session that publishes it does not have.
func TestTestamentPPT(t *testing.T) {
	r := newTestRouter(t)
	client := fullClient(t, r, testRealm)
	add := func(request wamp.ID, options wamp.Dict) {
		client.Send() <- &wamp.Call{
			Request:     request,
			Procedure:   wamp.MetaProcSessionAddTestament,
			Arguments:   wamp.List{testTopic, wamp.List{"bye"}, wamp.Dict{}},
			ArgumentsKw: wamp.Dict{"publish_options": options},
		}
	}
	add(1, wamp.Dict{wamp.OptPPTScheme: "x_custom"})
	require.Equal(t, wamp.ErrFeatureNotSupported, recvAs[*wamp.Error](t, client).Error)
	add(2, wamp.Dict{wamp.OptAcknowledge: true})
	recvAs[*wamp.Result](t, client)

	sub := fullClient(t, r, testRealm)
	sub.Send() <- &wamp.Subscribe{Request: 1, Topic: testTopic}
	recvAs[*wamp.Subscribed](t, sub)
	client.Close()
	require.Equal(t, wamp.List{"bye"}, recvAs[*wamp.Event](t, sub).Arguments)
	requireRouterWorks(t, r, testRealm)
}

// TestCallTimeoutRealmRemoved verifies that a call timeout does no harm if the
// realm of the call is gone when it ends.
func TestCallTimeoutRealmRemoved(t *testing.T) {
	for _, progress := range []bool{false, true} {
		t.Run(fmt.Sprintf("progress=%t", progress), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				r := newTestRouter(t)
				require.NoError(t, r.AddRealm(&RealmConfig{URI: testRealm2, AnonymousAuth: true}))
				callee := fullClient(t, r, testRealm2)
				callee.Send() <- &wamp.Register{Request: 1, Procedure: testProcedure}
				recvAs[*wamp.Registered](t, callee)

				caller := fullClient(t, r, testRealm2)
				options := wamp.Dict{wamp.OptTimeout: 5000, wamp.OptProgress: progress}
				caller.Send() <- &wamp.Call{Request: 1, Procedure: testProcedure, Options: options}
				recvAs[*wamp.Invocation](t, callee)
				if progress {
					caller.Send() <- &wamp.Call{Request: 1, Procedure: testProcedure, Options: options}
					recvAs[*wamp.Invocation](t, callee)
				}

				// The realm does not wait for the timeout.
				start := time.Now()
				r.RemoveRealm(testRealm2)
				require.Zero(t, time.Since(start))

				time.Sleep(10 * time.Second)
				requireRouterWorks(t, r, testRealm)
			})
		})
	}
}

// holdLog is a logger that holds the goroutine that logs a retry of a result
// until release is closed.
type holdLog struct {
	stdlog.StdLog
	held    chan struct{}
	release chan struct{}
}

func (l *holdLog) Println(v ...any) {
	if len(v) != 0 && v[0] == "Retry sending RESULT after" {
		close(l.held)
		<-l.release
	}
}

// TestDealerCloseWaitsForBackground verifies that Close returns only after the
// goroutines that the dealer started have ended, because they send to the
// channel that Close closes.
func TestDealerCloseWaitsForBackground(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		log := &holdLog{StdLog: logger, held: make(chan struct{}), release: make(chan struct{})}
		d := newDealer(log, false, true, true, nil)
		metaClient, metaRouter := transport.LinkedPeers()
		defer metaRouter.Close()
		defer metaClient.Close()
		d.SetMetaPeer(metaRouter)

		callee := newTestPeer()
		calleeSess := wamp.NewSession(callee, 1, nil, nil)
		d.Register(calleeSess, &wamp.Register{Request: 1, Procedure: testProcedure})
		recvAs[*wamp.Registered](t, callee)
		d.Call(wamp.NewSession(newTestPeer(), 2, nil, nil), &wamp.Call{Request: 1, Procedure: testProcedure})
		inv := recvAs[*wamp.Invocation](t, callee)

		// The caller has room for one result. The second one starts a
		// goroutine that sends it again, and the logger holds that goroutine.
		for i := range 2 {
			d.Yield(calleeSess, &wamp.Yield{Request: inv.Request,
				Options: wamp.Dict{wamp.OptProgress: true}, Arguments: wamp.List{i}})
		}
		<-log.held

		closed := make(chan struct{})
		go func() {
			d.Close()
			close(closed)
		}()
		synctest.Wait()
		select {
		case <-closed:
			t.Error("Close did not wait for the goroutine")
		default:
		}

		close(log.release)
		<-closed
	})
}

// TestAttachRouterClosed verifies that a client that comes too late gets an
// answer.
func TestAttachRouterClosed(t *testing.T) {
	r := newTestRouter(t)
	r.Close()

	client, server := transport.LinkedPeers()
	defer client.Close()
	go func() {
		client.Send() <- &wamp.Hello{Realm: testRealm, Details: clientRoles}
	}()
	require.Error(t, r.Attach(server))
	require.Equal(t, wamp.ErrSystemShutdown, recvAs[*wamp.Abort](t, client).Reason)
	require.Equal(t, -1, r.KillSessionsByAuthid(testRealm, "user1", 0))
	require.Equal(t, -1, r.KillSessionsByAuthrole(testRealm, "anonymous", "", "", 0))
}

// TestRealmClosedWhileInUse verifies the steps that can still reach a realm
// after it was removed from the router.
func TestRealmClosedWhileInUse(t *testing.T) {
	r := newTestRouter(t)
	rlm := r.(*router).realms[testRealm]
	r.RemoveRealm(testRealm)

	client, server := transport.LinkedPeers()
	defer client.Close()
	defer server.Close()
	_, err := rlm.authClient(1, struct{ remotePeer }{remotePeer{server}}, wamp.Dict{})
	require.NoError(t, err)
	require.Equal(t, -1, rlm.killSessionsFromRouter("authid", "user1", wamp.CloseNormal, "", 0))
}

// remotePeer is a peer that is not local, so that it must authenticate.
type remotePeer struct{ wamp.Peer }

func (remotePeer) IsLocal() bool { return false }

// TestSessionDetailsAreCopied verifies that the details handed to a client are
// not the ones that a later modify_details changes.
func TestSessionDetailsAreCopied(t *testing.T) {
	r := newTestRouter(t)
	client := fullClient(t, r, testRealm)
	get := func(request wamp.ID) wamp.Dict {
		client.Send() <- &wamp.Call{Request: request, Procedure: wamp.MetaProcSessionGet, Arguments: wamp.List{client.ID}}
		details, ok := recvAs[*wamp.Result](t, client).Arguments[0].(wamp.Dict)
		require.True(t, ok)
		return details
	}
	before := get(1)
	client.Send() <- &wamp.Call{Request: 2, Procedure: wamp.MetaProcSessionModifyDetails,
		Arguments: wamp.List{client.ID, wamp.Dict{"color": "red"}}}
	recvAs[*wamp.Result](t, client)

	require.NotContains(t, before, "color")
	require.Equal(t, "red", get(3)["color"])
}
