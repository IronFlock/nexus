package router

import (
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"sync"

	"github.com/ironflock/nexus/v3/router/auth"
	"github.com/ironflock/nexus/v3/stdlog"
	"github.com/ironflock/nexus/v3/transport"
	"github.com/ironflock/nexus/v3/wamp"
)

// Special ID for meta session.
const metaID = wamp.ID(1)

const (
	destroyedScope = "destroyed"
	detachedScope  = "detached"
)

type testament struct {
	topic   wamp.URI
	args    wamp.List
	kwargs  wamp.Dict
	options wamp.Dict
}
type testamentBucket struct {
	detached  []testament
	destroyed []testament
}

// A Realm is a WAMP routing and administrative domain, optionally protected by
// authentication and authorization. WAMP messages are only routed within a
// Realm.
type realm struct {
	uri wamp.URI

	broker Broker
	dealer Dealer

	authorizer Authorizer

	// authmethod -> Authenticator
	authenticators map[string]auth.Authenticator

	// session ID -> Session
	clients map[wamp.ID]*wamp.Session
	// session ID -> testament
	testaments map[wamp.ID]testamentBucket

	metaPeer  wamp.Peer
	metaSess  *wamp.Session
	metaIDGen *wamp.IDGen

	actionChan chan func()
	stopped    chan struct{}

	// Used by close() to wait for sessions to exit.
	waitHandlers sync.WaitGroup

	// Session meta-procedure registration ID -> handler map.
	metaProcMap map[wamp.ID]func(*wamp.Invocation) wamp.Message
	metaDone    chan struct{}

	closed    bool
	draining  bool
	closeLock sync.Mutex
	// drained holds sessions kicked by drain(). Their handlers exit with
	// shutdown=true and so do not close their own peers (reconnect
	// model); close() closes any still open, so a client that received
	// the GOODBYE but kept its connection cannot leak its peer goroutines.
	drained []*wamp.Session

	log   stdlog.StdLog
	debug bool

	localAuth  bool
	localAuthz bool

	// authorizeUnlocked calls the authorizer on a details snapshot without
	// holding the session lock. See RealmConfig.AuthorizeUnlocked.
	authorizeUnlocked bool

	metaStrict     bool
	metaIncDetails []string

	enableMetaKill   bool
	enableMetaModify bool

	// strictRequestIDs enforces sequential client-allocated request IDs per
	// WAMP §5.1.2. See RealmConfig.StrictRequestIDs.
	strictRequestIDs bool
}

var (
	shutdownGoodbye = &wamp.Goodbye{ //nolint:gochecknoglobals
		Reason:  wamp.ErrSystemShutdown,
		Details: wamp.Dict{},
	}
)

// newRealm creates a new realm with the given RealmConfig, broker and dealer.
func newRealm(config *RealmConfig, broker Broker, dealer Dealer, logger stdlog.StdLog, debug bool) (*realm, error) {
	if !config.URI.ValidURI(config.StrictURI, "") {
		return nil, fmt.Errorf(
			"invalid realm URI %v (URI strict checking %v)", config.URI, config.StrictURI)
	}

	r := &realm{
		uri:         config.URI,
		broker:      broker,
		dealer:      dealer,
		authorizer:  config.Authorizer,
		clients:     map[wamp.ID]*wamp.Session{},
		testaments:  map[wamp.ID]testamentBucket{},
		actionChan:  make(chan func()),
		stopped:     make(chan struct{}),
		metaIDGen:   new(wamp.IDGen),
		metaDone:    make(chan struct{}),
		metaProcMap: make(map[wamp.ID]func(*wamp.Invocation) wamp.Message, 9),
		log:         logger,
		debug:       debug,
		localAuth:   config.RequireLocalAuth,
		localAuthz:  config.RequireLocalAuthz,
		metaStrict:  config.MetaStrict,

		authorizeUnlocked: config.AuthorizeUnlocked,

		enableMetaKill:   config.EnableMetaKill,
		enableMetaModify: config.EnableMetaModify,

		strictRequestIDs: config.StrictRequestIDs,
	}

	if debug {
		if r.enableMetaKill {
			r.log.Println("Session meta kill procedures enabled")
		}
		if r.enableMetaKill {
			r.log.Println("Session meta modify_details procedure enabled")
		}
	}
	if r.metaStrict && len(config.MetaIncludeSessionDetails) != 0 {
		r.metaIncDetails = slices.Clone(config.MetaIncludeSessionDetails)
	}

	r.authenticators = map[string]auth.Authenticator{}
	for _, auth := range config.Authenticators {
		r.authenticators[auth.AuthMethod()] = auth
	}

	// If allowing anonymous authentication, then install an anonymous
	// authenticator if one has not already been provided in the config.
	if config.AnonymousAuth {
		if _, ok := r.authenticators["anonymous"]; !ok {
			r.authenticators["anonymous"] = &auth.AnonymousAuth{
				AuthRole: "anonymous",
			}
		}
	}

	r.setupMetaProcedures()

	go r.metaProcedureHandler()
	go r.run()

	return r, nil
}

func (r *realm) run() {
	for action := range r.actionChan {
		action()
	}
	close(r.stopped)
}

// close performs an orderly shutdown of the realm in five stages:
//
//  1. Kick — under closeLock (no new sessions can join), atomically with
//     the realm actor: snapshot every active client and EndRecv each. The
//     snapshot is what gets its peer closed in stage 5; we capture it now
//     because onLeave will have removed the entries from r.clients by
//     the time we reach the close stage.
//
//  2. Wait — block on waitHandlers until every session-handler goroutine
//     has finished its inbound loop and run onLeave. Per change in
//     handleSession, those goroutines no longer call sess.Close on the
//     shutdown path; that is deferred to stage 5 so the dealer/broker
//     actors stop before their peers close.
//
//  3. Wind down meta — EndRecv the internal meta session, wait for its
//     handler to exit. After this, no router-internal source can submit
//     to dealer/broker either.
//
//  4. Stop actors — dealer.close() and broker.close() drain their action
//     queues and exit their goroutines. Once these return, NO goroutine
//     in the realm will ever call trySend on any of the snapshotted
//     sessions. This ordering is what makes the close in stage 5
//     race-free against in-flight actions.
//
//  5. Close peers — finally close every snapshotted session's peer.
//     localPeer.Close is idempotent (via sync.Once), so a session that
//     left of its own accord between stages 1 and 5 simply no-ops.
//
// This staging is also the foundation for a future drain primitive
// needed for cluster-rolling-update support: stages 1-2 plus a soft
// "no new sessions" gate without proceeding to stage 4.
// drain gracefully sheds the realm's client sessions without shutting
// the realm down: it sets a soft gate so no new sessions are admitted,
// then kicks every current client with GOODBYE wamp.close.system_shutdown
// so reconnect-based clients re-establish on another node. Unlike close,
// it does NOT wait for handlers or stop the meta session, broker, or
// dealer — the realm stays fully functional so in-flight RPC/event
// forwarding (e.g. a clustering layer's relayed work) and meta
// procedures keep working until close is called. Idempotent; a later
// close still runs fully.
//
// Client peers are intentionally not closed here: a reconnecting client
// drops its own connection (the transport then reaps the peer), which is
// the whole point of reconnect-based draining. Any client that ignores
// the GOODBYE is torn down by the eventual close.
func (r *realm) drain() {
	r.closeLock.Lock()
	if r.closed || r.draining {
		r.closeLock.Unlock()
		return
	}
	r.draining = true
	// Kick the current clients atomically inside the realm actor, so the
	// set kicked is exactly the set present (no races with on_join), and
	// remember them so close() can reap any peer whose client kept its
	// connection open after the GOODBYE.
	ch := make(chan struct{})
	r.actionChan <- func() {
		for _, c := range r.clients {
			r.drained = append(r.drained, c)
			c.EndRecv(shutdownGoodbye)
		}
		close(ch)
	}
	<-ch
	r.closeLock.Unlock()
}

func (r *realm) close() {
	// closeLock is held in mutual exclusion with the router starting any
	// new session handlers for this realm.
	r.closeLock.Lock()
	if r.closed {
		// This realm is already closed.
		r.closeLock.Unlock()
		return
	}
	r.closed = true

	// Stage 1: kick + snapshot. Done atomically inside the realm actor so
	// the snapshot reflects exactly the set of clients that received the
	// EndRecv goodbye.
	var pendingClose []*wamp.Session
	ch := make(chan struct{})
	r.actionChan <- func() {
		for _, c := range r.clients {
			pendingClose = append(pendingClose, c)
			c.EndRecv(shutdownGoodbye)
		}
		close(ch)
	}
	<-ch
	r.closeLock.Unlock()

	// Stage 2: wait for session-handler goroutines. They run onLeave and
	// then return without closing their peer (per shutdown=true branch
	// in handleSession).
	r.waitHandlers.Wait()

	// Stage 3: wind down the meta session.
	r.metaSess.EndRecv(shutdownGoodbye)
	<-r.metaDone

	// Stage 4: stop dealer + broker actors. handleInboundMessages and
	// metaProcedureHandler are the only paths that submit work to them;
	// both have exited, so closing now drains any tail actions and
	// terminates the actor goroutines.
	r.dealer.Close()
	r.broker.Close()

	// Stage 5: close the peers. Safe now because no goroutine in the
	// realm can call trySend on any of these sessions anymore. Also
	// close the meta linked-pair so the transport's internal
	// forwarder goroutines exit cleanly (the upstream localPeer just
	// released its references; the forwarder-based localPeer needs
	// an explicit Close on each side).
	for _, c := range pendingClose {
		c.Close()
	}
	// Close peers of sessions kicked by a prior drain() but left open for
	// reconnect. Close is idempotent (closeOnce), so clients that already
	// disconnected are unaffected; clients that ignored the GOODBYE have
	// their peer goroutines reaped here.
	for _, c := range r.drained {
		c.Close()
	}
	r.metaPeer.Close()
	r.metaSess.Peer.Close()

	// Finally close the realm's own action channel and wait for its run
	// goroutine to exit.
	close(r.actionChan)
	<-r.stopped
}

func (r *realm) setupMetaProcedures() {
	// Create a local client for publishing meta events.
	r.createMetaSession()

	// Register to handle session meta procedures.
	r.registerMetaProcedure(wamp.MetaProcSessionCount, r.sessionCount)
	r.registerMetaProcedure(wamp.MetaProcSessionList, r.sessionList)
	r.registerMetaProcedure(wamp.MetaProcSessionGet, r.sessionGet)
	if r.enableMetaKill {
		r.registerMetaProcedure(wamp.MetaProcSessionKill, r.sessionKill)
		r.registerMetaProcedure(wamp.MetaProcSessionKillByAuthid, r.sessionKillByAuthid)
		r.registerMetaProcedure(wamp.MetaProcSessionKillByAuthrole, r.sessionKillByAuthrole)
		r.registerMetaProcedure(wamp.MetaProcSessionKillAll, r.sessionKillAll)
	}
	if r.enableMetaModify {
		r.registerMetaProcedure(wamp.MetaProcSessionModifyDetails, r.sessionModifyDetails)
	}
	// Register to handle registration meta procedures.
	r.registerMetaProcedure(wamp.MetaProcRegList, r.dealer.RegList)
	r.registerMetaProcedure(wamp.MetaProcRegLookup, r.dealer.RegLookup)
	r.registerMetaProcedure(wamp.MetaProcRegMatch, r.dealer.RegMatch)
	r.registerMetaProcedure(wamp.MetaProcRegGet, r.dealer.RegGet)
	r.registerMetaProcedure(wamp.MetaProcRegListCallees, r.dealer.RegListCallees)
	r.registerMetaProcedure(wamp.MetaProcRegCountCallees, r.dealer.RegCountCallees)

	// Register to handle subscription meta procedures.
	r.registerMetaProcedure(wamp.MetaProcSubList, r.broker.SubList)
	r.registerMetaProcedure(wamp.MetaProcSubLookup, r.broker.SubLookup)
	r.registerMetaProcedure(wamp.MetaProcSubMatch, r.broker.SubMatch)
	r.registerMetaProcedure(wamp.MetaProcSubGet, r.broker.SubGet)
	r.registerMetaProcedure(wamp.MetaProcSubListSubscribers, r.broker.SubListSubscribers)
	r.registerMetaProcedure(wamp.MetaProcSubCountSubscribers, r.broker.SubCountSubscribers)
	r.registerMetaProcedure(wamp.MetaProcSubCountSuscribers, r.broker.SubCountSubscribers) //nolint:staticcheck // registers the deprecated alias on purpose
	r.registerMetaProcedure(wamp.MetaProcEventHistory, r.broker.SubEventHistory)

	// Register to handle testament meta procedures.
	r.registerMetaProcedure(wamp.MetaProcSessionAddTestament, r.testamentAdd)
	r.registerMetaProcedure(wamp.MetaProcSessionFlushTestaments, r.testamentFlush)
	r.registerMetaProcedure(wamp.MetaProcSessionListTestaments, r.testamentList)
}

// createMetaSession creates and starts a session that runs in this realm, and
// bridges two peers. One peer, the r.metaSess, is associated with the router
// and handles meta session requests. The other, r.metaPeer, is the remote
// (client) side of the router uplink and is used as the interface to send meta
// session messages to. Sending a PUBLISH message to it will result in the
// router publishing the event to any subscribers.
func (r *realm) createMetaSession() {
	cli, rtr := transport.LinkedPeers()
	r.metaPeer = cli

	r.dealer.SetMetaPeer(cli)

	// This session is the local leg of the router uplink.
	r.metaSess = wamp.NewSession(rtr, metaID, wamp.Dict{"authrole": "trusted"}, nil)

	// Run the handler for messages from the meta session. The peers
	// are intentionally NOT closed here — the dealer continues to
	// send meta events to r.metaPeer during its drain in realm.close,
	// and closing too early would race those sends. Realm.close
	// closes both meta peers after dealer.close + broker.close.
	go func() {
		_, _, err := r.handleInboundMessages(r.metaSess)
		if err != nil {
			r.log.Println("meta session handler should never return error, got:", err)
		}
	}()
	if r.debug {
		r.log.Println("Started meta-session", r.metaSess)
	}
}

// onJoin is called when a non-meta session joins this realm. The session is
// stored in the realm's clients and a meta event is published.
//
// Note: onJoin() is called from handleSession, not handleInboundMessages, so
// that it is not called for the meta client.
func (r *realm) onJoin(sess *wamp.Session) {
	sync := make(chan struct{})
	r.actionChan <- func() {
		r.clients[sess.ID] = sess
		close(sync)
	}
	<-sync

	// Session Meta Events MUST be dispatched by the Router to the same realm
	// as the WAMP session which triggered the event.
	//
	// WAMP spec only specifies publishing "session", "authid", "authrole",
	// "authmethod", "authprovider", "transport". This implementation publishes
	// all details except transport.auth.
	sess.Lock()
	output := r.cleanSessionDetails(sess.Details)
	sess.Unlock()
	r.metaPeer.Send() <- &wamp.Publish{
		Request:   wamp.GlobalID(),
		Topic:     wamp.MetaEventSessionOnJoin,
		Arguments: wamp.List{output},
	}
}

// onLeave is called when a non-meta session leaves this realm. The session is
// removed from the realm's clients and a meta event is published.
//
// If the session handler exited due to realm shutdown, then remove the session
// from broker, dealer, and realm without generating meta events. If not
// shutdown, then remove the session and generate meta events as appropriate.
//
// There is no point to generating meta events at realm shutdown since those
// events would only be received by meta event subscribers that had not been
// removed yet, and clients are removed in any order.
//
// Note: onLeave() must be called from outside handleInboundMessages so that it
// is not called for the meta client.
func (r *realm) onLeave(sess *wamp.Session, shutdown, killAll bool) {
	var testaments testamentBucket
	var hasTstm bool
	sync := make(chan struct{})
	r.actionChan <- func() {
		delete(r.clients, sess.ID)
		testaments, hasTstm = r.testaments[sess.ID]
		if hasTstm {
			delete(r.testaments, sess.ID)
		}

		// If realm is shutdown, do not bother to remove session from broker
		// and dealer. They will be closed after sessions are closed.
		if !shutdown {
			r.dealer.RemoveSession(sess)
			r.broker.RemoveSession(sess)
		}
		close(sync)
	}
	<-sync

	if shutdown || killAll {
		return
	}
	if hasTstm {
		sendTestaments := func(testaments []testament) {
			for i := range testaments {
				r.metaPeer.Send() <- &wamp.Publish{
					Request:     wamp.GlobalID(),
					Topic:       testaments[i].topic,
					Arguments:   testaments[i].args,
					ArgumentsKw: testaments[i].kwargs,
					Options:     testaments[i].options,
				}
			}
		}
		sendTestaments(testaments.detached)
		sendTestaments(testaments.destroyed)
	}
	r.metaPeer.Send() <- &wamp.Publish{
		Request: wamp.GlobalID(),
		Topic:   wamp.MetaEventSessionOnLeave,
		Arguments: wamp.List{
			sess.ID,
			sess.Details["authid"],
			sess.Details["authrole"]},
	}
}

// HandleSession starts a session attached to this realm.
//
// Routing occurs only between WAMP Sessions that have joined the same Realm.
//
// welcome, if not nil, is queued to the session before the session becomes
// visible to the rest of the realm (onJoin), so it is always the first
// message the client receives. Anything that reacts to the join -- a
// wamp.session.kill triggered by wamp.session.on_join, a drain, an event --
// queues behind it. If the realm is closed the welcome is not sent and an
// error is returned, so the caller can still ABORT the handshake.
func (r *realm) handleSession(sess *wamp.Session, welcome wamp.Message) error {
	// The lock is held in mutual exclusion with the closing of the realm. This
	// ensures that no new session handler can start once the realm is closing,
	// during which the realm waits for all existing session handlers to exit.
	r.closeLock.Lock()
	if r.closed || r.draining {
		r.closeLock.Unlock()
		err := errors.New("realm closed")
		return err
	}

	// Nothing else can reach this session yet, so its outbound queue is
	// empty and, being buffered for every router-created peer, accepts the
	// WELCOME without blocking while the lock is held.
	if welcome != nil {
		sess.Send() <- welcome
	}

	r.waitHandlers.Add(1)

	// Ensure session is capable of receiving exit signal before releasing
	// lock.
	r.onJoin(sess)
	r.closeLock.Unlock()

	if r.debug {
		r.log.Println("Handling messages for session", sess)
	}
	go func() {
		shutdown, killAll, err := r.handleInboundMessages(sess)
		if err != nil {
			abortMsg := wamp.Abort{
				Reason:  wamp.ErrProtocolViolation,
				Details: wamp.Dict{wamp.OptMessage: err.Error()},
			}
			r.log.Println("Aborting session", sess, ":", err)
			select {
			case sess.Send() <- &abortMsg:
			default:
			}
		}
		r.onLeave(sess, shutdown, killAll)
		// On a non-shutdown exit (client disconnect, GOODBYE), close the
		// peer here as before. On realm shutdown, the realm closes the
		// peer in close() AFTER dealer.close/broker.close have stopped
		// their actor goroutines, so an in-flight trySend cannot race
		// against the peer's chan-close. Without that ordering the race
		// detector flags it (and pre-trySend-recover code crashed).
		if !shutdown {
			sess.Close()
		}
		r.waitHandlers.Done()
	}()

	return nil
}

// clientAllocatedRequestID returns the client-allocated session-scope
// Request ID from messages that allocate one (per WAMP §5.1.2: PUBLISH,
// SUBSCRIBE, UNSUBSCRIBE, REGISTER, UNREGISTER, CALL). Messages that
// merely reference a previously-allocated ID — CANCEL (CALL.Request),
// YIELD (INVOCATION.Request, router-allocated), and ERROR — are not
// counted, so the second return is false.
func clientAllocatedRequestID(msg wamp.Message) (wamp.ID, bool) {
	switch m := msg.(type) {
	case *wamp.Publish:
		return m.Request, true
	case *wamp.Subscribe:
		return m.Request, true
	case *wamp.Unsubscribe:
		return m.Request, true
	case *wamp.Register:
		return m.Request, true
	case *wamp.Unregister:
		return m.Request, true
	case *wamp.Call:
		return m.Request, true
	}
	return 0, false
}

// handleInboundMessages handles the messages sent from a client session to the
// router.
func (r *realm) handleInboundMessages(sess *wamp.Session) (bool, bool, error) {
	if r.debug {
		defer r.log.Println("Ended session", sess)
	}
	recv := sess.Recv()
	recvDone := sess.RecvDone()

	// Per WAMP §5.1.2, client-allocated Request IDs in the session scope
	// MUST start at 1 and increment by 1. Track the next expected value
	// when StrictRequestIDs is enabled for this realm. The meta session is
	// exempt because its ID generator is router-internal and trusted.
	var nextReqID wamp.ID = 1
	enforceSeq := r.strictRequestIDs && sess != r.metaSess

	for {
		var msg wamp.Message
		var open bool
		select {
		case msg, open = <-recv:
			if !open {
				r.log.Println("Lost", sess)
				return false, false, nil
			}
		case <-recvDone:
			goodbye := sess.Goodbye()
			switch goodbye {
			case shutdownGoodbye, wamp.NoGoodbye:
				if r.debug {
					r.log.Printf("Stop session %s: system shutdown", sess)
				}
				select {
				case sess.Send() <- goodbye:
				default:
				}
				return true, false, nil
			}
			if r.debug {
				r.log.Printf("Kill session %s: %s", sess, goodbye.Reason)
			}
			var killAll bool
			if _, ok := goodbye.Details["all"]; ok {
				killAll = true
			}
			select {
			case sess.Send() <- goodbye:
			default:
			}
			return false, killAll, nil
		}

		if r.debug {
			r.log.Printf("Session %s submitting %s: %+v", sess,
				msg.MessageType(), msg)
		}

		// Note: meta session is always authorized.
		if r.authorizer != nil && sess != r.metaSess && !r.authzMessage(sess, msg) {
			// Not authorized; error response sent; do not process message.
			continue
		}

		// WAMP §5.1.2 sequential-request-ID enforcement, opt-in per realm.
		// Returning an error here causes the caller to send an ABORT with
		// wamp.error.protocol_violation and close the session.
		if enforceSeq {
			if id, isClientAllocated := clientAllocatedRequestID(msg); isClientAllocated {
				if id != nextReqID {
					return false, false, fmt.Errorf(
						"non-sequential session-scope request ID: got %d, want %d (WAMP §5.1.2)",
						id, nextReqID)
				}
				nextReqID++
			}
		}

		switch msg := msg.(type) {
		case *wamp.Publish:
			r.broker.Publish(sess, msg)
		case *wamp.Yield:
			r.dealer.Yield(sess, msg)
		case *wamp.Call:
			r.dealer.Call(sess, msg)
		case *wamp.Cancel:
			r.dealer.Cancel(sess, msg)
		case *wamp.Subscribe:
			r.broker.Subscribe(sess, msg)
		case *wamp.Register:
			r.dealer.Register(sess, msg)
		case *wamp.Unsubscribe:
			r.broker.Unsubscribe(sess, msg)
		case *wamp.Unregister:
			r.dealer.Unregister(sess, msg)

		case *wamp.Error:
			// An INVOCATION error is the only type of ERROR message the router
			// should receive.
			if msg.Type != wamp.INVOCATION {
				return false, false, fmt.Errorf("invalid ERROR received: %v", msg)
			}
			r.dealer.Error(sess, msg)

		case *wamp.Goodbye:
			// Handle client leaving realm.
			gmMsg := &wamp.Goodbye{
				Reason:  wamp.ErrGoodbyeAndOut,
				Details: wamp.Dict{},
			}
			select {
			case sess.Send() <- gmMsg:
			default:
			}
			if r.debug {
				r.log.Println("GOODBYE from session", sess, "reason:", msg.Reason)
			}
			return false, false, nil

		default:
			// Received unrecognized message type.
			return false, false, fmt.Errorf("unexpected %v", msg.MessageType())
		}
	}
}

// authzMessage checks if the session is authorized to send the message. If
// authorization fails or if the session is not authorized, then an error
// response is returned to the client, and this method returns false.
func (r *realm) authzMessage(sess *wamp.Session, msg wamp.Message) bool {
	// If the client is local, then do not check authorization, unless
	// requested in config.
	if sess.IsLocal() && !r.localAuthz {
		return true
	}

	var isAuthz bool
	var err error
	if r.authorizeUnlocked {
		// Snapshot the details under the lock, then authorize without it, so
		// a blocking Authorizer delays only this session's own messages and
		// never the broker, which locks subscriber sessions while filtering.
		sess.Lock()
		details := make(wamp.Dict, len(sess.Details))
		for k, v := range sess.Details {
			details[k] = v
		}
		sess.Unlock()
		isAuthz, err = r.authorizer.Authorize(&wamp.Session{ID: sess.ID, Details: details}, msg)
	} else {
		// Create a safe session to prevent access to the session.Peer.
		safeSession := &wamp.Session{
			ID:      sess.ID,
			Details: sess.Details,
		}

		// Write-lock the session, because there is no telling what the
		// Authorizer will do to the session details.
		sess.Lock()
		isAuthz, err = r.authorizer.Authorize(safeSession, msg)
		sess.Unlock()
	}

	if !isAuthz {
		skipResponse := false
		errRsp := &wamp.Error{Type: msg.MessageType(), Details: wamp.Dict{}}
		// Get the Request from request types of messages.
		switch msg := msg.(type) {
		case *wamp.Publish:
			// a publish error should only be sent when OptAcknowledge is set.
			if pubAck, _ := msg.Options[wamp.OptAcknowledge].(bool); !pubAck {
				skipResponse = true
			}
			errRsp.Request = msg.Request
		case *wamp.Subscribe:
			errRsp.Request = msg.Request
		case *wamp.Unsubscribe:
			errRsp.Request = msg.Request
		case *wamp.Register:
			errRsp.Request = msg.Request
		case *wamp.Unregister:
			errRsp.Request = msg.Request
		case *wamp.Call:
			errRsp.Request = msg.Request
		case *wamp.Cancel:
			errRsp.Request = msg.Request
		case *wamp.Yield:
			errRsp.Request = msg.Request
		}
		if err != nil {
			// Error trying to authorize. Include error message.
			errRsp.Error = wamp.ErrAuthorizationFailed
			errRsp.Arguments = wamp.List{err.Error()}
			r.log.Println("Client", sess, "authorization failed:", err)
		} else {
			// Session not authorized. The inability to return a message is
			// intentional, so as not to encourage returning information that
			// could disclose any clues about authorization to an attacker.
			errRsp.Error = wamp.ErrNotAuthorized
			r.log.Println("Client", sess, msg.MessageType(), "not authorized")
		}
		if !skipResponse {
			select {
			case sess.Send() <- errRsp:
			default:
				r.log.Println("!!! client blocked, could not send authz error")
			}
		}
		return false
	}
	return true
}

// authClient authenticates the client according to the authmethods in the
// HELLO message details and the authenticators available for this realm.
func (r *realm) authClient(sid wamp.ID, client wamp.Peer, details wamp.Dict) (*wamp.Welcome, error) {
	// If the client is local, then no authentication is required.
	if client.IsLocal() && !r.localAuth {
		// Create welcome details for local client.
		authid, _ := wamp.AsString(details["authid"])
		if authid == "" {
			authid = strconv.FormatUint(uint64(wamp.GlobalID()), 16)
		}
		details = wamp.Dict{
			"authid":       authid,
			"authrole":     "trusted",
			"authmethod":   "local",
			"authprovider": "static",
			"roles": wamp.Dict{
				wamp.RoleBroker: r.broker.Role(),
				wamp.RoleDealer: r.dealer.Role(),
			},
		}
		return &wamp.Welcome{Details: details}, nil
	}

	// The default authentication method is "WAMP-Anonymous" if client does not
	// specify otherwise.
	_authmethods, _ := wamp.AsList(details["authmethods"])
	if len(_authmethods) == 0 {
		_authmethods = append(_authmethods, "anonymous")
	}

	var authmethods []string
	for _, val := range _authmethods {
		am, ok := wamp.AsString(val)
		if !ok {
			r.log.Println("!! Could not convert authmethod:", val)
			continue
		}
		if am == "" {
			continue
		}
		authmethods = append(authmethods, am)
	}
	if len(authmethods) == 0 {
		return nil, errors.New("no authentication supplied")
	}

	authr, method := r.getAuthenticator(authmethods)
	if authr == nil {
		return nil, errors.New("could not authenticate with any method")
	}

	// Expose the target realm URI to the authenticator. The HELLO carries
	// the realm as a separate message field from Details, so without this
	// dynamic authenticators that share one instance across multiple realms
	// can't tell which realm the client is requesting. Key is namespaced
	// under "nexus." to avoid collision with future WAMP-spec details
	// fields (mirrors how nexus already namespaces "transport.auth.*").
	details["nexus.session.realm"] = string(r.uri)

	// Return welcome message or error.
	welcome, err := authr.Authenticate(sid, details, client)
	if err != nil {
		return nil, err
	}
	welcome.Details["authmethod"] = method
	welcome.Details["roles"] = wamp.Dict{
		wamp.RoleBroker: r.broker.Role(),
		wamp.RoleDealer: r.dealer.Role(),
	}
	return welcome, nil
}

// getAuthenticator finds the first authenticator registered for the methods.
//
// The authenticators do not change once the realm exists, so they are read
// without the realm goroutine. The realm may close while a client joins, and
// then that goroutine is gone.
func (r *realm) getAuthenticator(methods []string) (auth.Authenticator, string) {
	for _, method := range methods {
		if a, ok := r.authenticators[method]; ok {
			return a, method
		}
	}
	return nil, ""
}

func (r *realm) registerMetaProcedure(procedure wamp.URI, f func(*wamp.Invocation) wamp.Message) {
	// Register the meta procedure. The "disclose_caller" option must be
	// enabled for the testament API and the meta session API.
	r.metaPeer.Send() <- &wamp.Register{
		Request: r.metaIDGen.Next(),
		Options: wamp.Dict{
			"disclose_caller": true,
		},
		Procedure: procedure,
	}
	msg := <-r.metaPeer.Recv()
	if msg == nil {
		// This would only happen if the meta client was closed before or
		// during meta procedure registration at realm startup. Safety first.
		return
	}
	reg, ok := msg.(*wamp.Registered)
	if !ok {
		err, ok := msg.(*wamp.Error)
		if !ok {
			if _, ok = msg.(*wamp.Goodbye); ok {
				r.log.Println("Shutdown during meta procedure registration")
				return
			}
			r.log.Println("PANIC! Received unexpected", msg.MessageType())
			panic("cannot register meta procedure")
		}
		errMsg := fmt.Sprintf(
			"PANIC! Failed to register session meta procedure: %v", err.Error)
		if len(err.Arguments) != 0 {
			errMsg += fmt.Sprint(": ", err.Arguments[0])
		}
		r.log.Print(errMsg)
		panic(errMsg)
	}
	r.metaProcMap[reg.Registration] = f
}

func (r *realm) metaProcedureHandler() {
	defer close(r.metaDone)
	var rsp wamp.Message
	for msg := range r.metaPeer.Recv() {
		switch msg := msg.(type) {
		case *wamp.Invocation:
			metaProcHandler, ok := r.metaProcMap[msg.Registration]
			if !ok {
				r.metaPeer.Send() <- &wamp.Error{
					Type:    msg.MessageType(),
					Request: msg.Request,
					Details: wamp.Dict{},
					Error:   wamp.ErrNoSuchProcedure,
				}
				continue
			}
			rsp = metaProcHandler(msg)
		case *wamp.Goodbye:
			if r.debug {
				r.log.Print("Session meta procedure handler exiting GOODBYE")
			}
			return
		default:
			r.log.Println("Meta procedure received unexpected", msg.MessageType())
		}
		r.metaPeer.Send() <- rsp
	}
}

// sessionCount is a session meta procedure that obtains the number of sessions
// currently attached to the realm.
func (r *realm) sessionCount(msg *wamp.Invocation) wamp.Message {
	var filter []string
	if len(msg.Arguments) != 0 {
		filterList, ok := wamp.AsList(msg.Arguments[0])
		if !ok {
			return &wamp.Error{
				Type:    wamp.INVOCATION,
				Error:   wamp.ErrInvalidArgument,
				Request: msg.Request,
				Details: wamp.Dict{},
			}
		}
		filter, ok = wamp.ListToStrings(filterList)
		if !ok {
			return &wamp.Error{
				Type:    wamp.INVOCATION,
				Error:   wamp.ErrInvalidArgument,
				Request: msg.Request,
				Details: wamp.Dict{},
			}
		}
	}
	retChan := make(chan int)

	if len(filter) == 0 {
		r.actionChan <- func() {
			retChan <- len(r.clients)
		}
	} else {
		r.actionChan <- func() {
			var nclients int
			for _, sess := range r.clients {
				sess.Lock()
				authrole, _ := wamp.AsString(sess.Details["authrole"])
				sess.Unlock()
				if slices.Contains(filter, authrole) {
					nclients++
				}
			}
			retChan <- nclients
		}
	}
	nclients := <-retChan
	return &wamp.Yield{
		Request:   msg.Request,
		Arguments: wamp.List{nclients},
	}
}

// sessionList is a session meta procedure that retrieves a list of the session
// IDs for all sessions currently attached to the realm.
func (r *realm) sessionList(msg *wamp.Invocation) wamp.Message {
	var filter []string
	if len(msg.Arguments) != 0 {
		filterList, ok := wamp.AsList(msg.Arguments[0])
		if !ok {
			return &wamp.Error{
				Type:    wamp.INVOCATION,
				Error:   wamp.ErrInvalidArgument,
				Request: msg.Request,
				Details: wamp.Dict{},
			}
		}
		filter, ok = wamp.ListToStrings(filterList)
		if !ok {
			return &wamp.Error{
				Type:    wamp.INVOCATION,
				Error:   wamp.ErrInvalidArgument,
				Request: msg.Request,
				Details: wamp.Dict{},
			}
		}
	}
	retChan := make(chan []wamp.ID)

	if len(filter) == 0 {
		r.actionChan <- func() {
			ids := make([]wamp.ID, len(r.clients))
			count := 0
			for sid := range r.clients {
				ids[count] = sid
				count++
			}
			retChan <- ids
		}
	} else {
		r.actionChan <- func() {
			var ids []wamp.ID
			for sid, sess := range r.clients {
				sess.Lock()
				authrole, _ := wamp.AsString(sess.Details["authrole"])
				sess.Unlock()
				if slices.Contains(filter, authrole) {
					ids = append(ids, sid)
				}
			}
			retChan <- ids
		}
	}
	list := <-retChan
	return &wamp.Yield{Request: msg.Request, Arguments: wamp.List{list}}
}

// sessionGet is the session meta procedure that retrieves information on a
// specific session.
func (r *realm) sessionGet(msg *wamp.Invocation) wamp.Message {
	if len(msg.Arguments) == 0 {
		return makeError(msg.Request, wamp.ErrNoSuchSession)
	}

	sid, ok := wamp.AsID(msg.Arguments[0])
	if !ok {
		return makeError(msg.Request, wamp.ErrNoSuchSession)
	}

	retChan := make(chan *wamp.Session)
	r.actionChan <- func() {
		sess := r.clients[sid]
		retChan <- sess
	}
	sess := <-retChan
	if sess == nil {
		return makeError(msg.Request, wamp.ErrNoSuchSession)
	}

	// WAMP spec only specifies returning "session", "authid", "authrole",
	// "authmethod", "authprovider", and "transport". All details are returned
	// in this implementation, except transport.auth, unless Config.MetaStrict
	// is set to true.
	sess.Lock()
	output := r.cleanSessionDetails(sess.Details)
	sess.Unlock()

	return &wamp.Yield{
		Request:   msg.Request,
		Arguments: wamp.List{output},
	}
}

// sessionKill is a session meta procedure that closes a single session
// identified by session ID.
//
// The caller of this meta procedure may only specify session IDs other than
// its own session. Specifying the caller's own session will result in a
// wamp.error.no_such_session since no other session with that ID exists.
func (r *realm) sessionKill(msg *wamp.Invocation) wamp.Message {
	if len(msg.Arguments) == 0 {
		return makeError(msg.Request, wamp.ErrNoSuchSession)
	}

	sid, ok := wamp.AsID(msg.Arguments[0])
	if !ok {
		return makeError(msg.Request, wamp.ErrNoSuchSession)
	}
	caller, _ := wamp.AsID(msg.Details["caller"])
	if caller == sid {
		return makeError(msg.Request, wamp.ErrNoSuchSession)
	}

	reason, _ := wamp.AsURI(msg.ArgumentsKw["reason"])
	if reason != "" && !reason.ValidURI(false, "") {
		return makeError(msg.Request, wamp.ErrInvalidURI)
	}
	message, _ := wamp.AsString(msg.ArgumentsKw["message"])

	err := r.killSession(sid, reason, message)
	if err != nil {
		return makeError(msg.Request, wamp.ErrNoSuchSession)
	}

	return &wamp.Yield{
		Request: msg.Request,
	}
}

// sessionKillByAuthid is a session meta procedure that closes all currently
// connected sessions that have the specified authid. If the caller's own
// session has the specified authid, the caller's session is excluded from the
// closed sessions.
func (r *realm) sessionKillByAuthid(msg *wamp.Invocation) wamp.Message {
	if len(msg.Arguments) == 0 {
		return makeError(msg.Request, wamp.ErrNoSuchSession)
	}

	authid, ok := wamp.AsString(msg.Arguments[0])
	if !ok {
		return makeError(msg.Request, wamp.ErrNoSuchSession)
	}

	reason, _ := wamp.AsURI(msg.ArgumentsKw["reason"])
	if reason != "" && !reason.ValidURI(false, "") {
		return makeError(msg.Request, wamp.ErrInvalidURI)
	}
	message, _ := wamp.AsString(msg.ArgumentsKw["message"])

	caller, _ := wamp.AsID(msg.Details["caller"])
	count := r.killSessionsByDetail("authid", authid, reason, message, caller)
	return &wamp.Yield{
		Request:   msg.Request,
		Arguments: wamp.List{count},
	}
}

// sessionKillByAuthrole is a session meta procedure that closes all currently
// connected sessions that have the specified authrole. If the caller's own
// session has the specified authrole, the caller's session is excluded from
// the closed sessions.
func (r *realm) sessionKillByAuthrole(msg *wamp.Invocation) wamp.Message {
	if len(msg.Arguments) == 0 {
		return makeError(msg.Request, wamp.ErrNoSuchSession)
	}

	authrole, ok := wamp.AsString(msg.Arguments[0])
	if !ok {
		return makeError(msg.Request, wamp.ErrNoSuchSession)
	}

	reason, _ := wamp.AsURI(msg.ArgumentsKw["reason"])
	if reason != "" && !reason.ValidURI(false, "") {
		return makeError(msg.Request, wamp.ErrInvalidURI)
	}
	message, _ := wamp.AsString(msg.ArgumentsKw["message"])

	caller, _ := wamp.AsID(msg.Details["caller"])
	count := r.killSessionsByDetail("authrole", authrole, reason, message, caller)
	return &wamp.Yield{
		Request:   msg.Request,
		Arguments: wamp.List{count},
	}
}

// sessionKillAll is a session meta procedure that closes all currently
// connected sessions in the caller's realm. The caller's own session is
// excluded from the closed sessions.
func (r *realm) sessionKillAll(msg *wamp.Invocation) wamp.Message {
	reason, _ := wamp.AsURI(msg.ArgumentsKw["reason"])
	if reason != "" && !reason.ValidURI(false, "") {
		return makeError(msg.Request, wamp.ErrInvalidURI)
	}
	message, _ := wamp.AsString(msg.ArgumentsKw["message"])

	caller, _ := wamp.AsID(msg.Details["caller"])
	count := r.killAllSessions(reason, message, caller)
	return &wamp.Yield{
		Request:   msg.Request,
		Arguments: wamp.List{count},
	}
}

// sessionModifyDetails is a non-standard session meta procedure that modifies
// the details of a session.
//
// # Positional arguments
//
// 1. `session|id` - The ID of the session to modify.
// 2. `details|dict` - Details delta.
func (r *realm) sessionModifyDetails(msg *wamp.Invocation) wamp.Message {
	if len(msg.Arguments) < 2 {
		return makeError(msg.Request, wamp.ErrInvalidArgument)
	}
	sid, ok := wamp.AsID(msg.Arguments[0])
	if !ok {
		return makeError(msg.Request, wamp.ErrInvalidArgument)
	}
	if sid == r.metaSess.ID {
		return makeError(msg.Request, wamp.ErrNoSuchSession)
	}
	delta, ok := wamp.AsDict(msg.Arguments[1])
	if !ok {
		return makeError(msg.Request, wamp.ErrInvalidArgument)
	}
	// Not allowed to modify session ID.
	if _, ok = delta["session"]; ok {
		return makeError(msg.Request, wamp.ErrInvalidArgument)
	}

	done := make(chan struct{})
	r.actionChan <- func() {
		var sess *wamp.Session
		if sess, ok = r.clients[sid]; ok {
			r.modifySessionDetails(sess, delta)
		}
		close(done)
	}
	<-done

	if !ok {
		return makeError(msg.Request, wamp.ErrNoSuchSession)
	}

	return &wamp.Yield{Request: msg.Request}
}

// testamentAdd adds a new publication which is executed when the client is
// detached (when session resumption is implemented) or destroyed (when the
// transport is lost).
func (r *realm) testamentAdd(msg *wamp.Invocation) wamp.Message {
	caller, ok := wamp.AsID(msg.Details["caller"])
	if !ok || len(msg.Arguments) < 3 {
		return makeError(msg.Request, wamp.ErrInvalidArgument)
	}
	topic, ok := wamp.AsURI(msg.Arguments[0])
	if !ok {
		return makeError(msg.Request, wamp.ErrInvalidArgument)
	}
	args, ok := wamp.AsList(msg.Arguments[1])
	if !ok {
		return makeError(msg.Request, wamp.ErrInvalidArgument)
	}
	kwargs, ok := wamp.AsDict(msg.Arguments[2])
	if !ok {
		return makeError(msg.Request, wamp.ErrInvalidArgument)
	}
	options, ok := wamp.AsDict(msg.ArgumentsKw["publish_options"])
	if !ok {
		options = wamp.Dict{}
	}
	// The meta session publishes the testament, and it does not support the
	// payload passthru mode.
	if pptScheme, _ := options[wamp.OptPPTScheme].(string); pptScheme != "" {
		return makeError(msg.Request, wamp.ErrFeatureNotSupported)
	}
	scope, ok := wamp.AsString(msg.ArgumentsKw["scope"])
	if !ok || scope == "" {
		scope = destroyedScope
	}
	if scope != destroyedScope && scope != detachedScope {
		return makeError(msg.Request, wamp.ErrInvalidArgument)
	}
	if r.debug {
		r.log.Println("Adding", scope, "testament for session", caller)
	}

	r.actionChan <- func() {
		// A map returns the "zero value" if a key doesn't exist, so there are
		// nils for the arrays which are equal to empty arrays
		testaments := r.testaments[caller]
		t := testament{
			args:    args,
			kwargs:  kwargs,
			options: options,
			topic:   topic,
		}
		if scope == destroyedScope {
			testaments.destroyed = append(testaments.destroyed, t)
		} else {
			testaments.detached = append(testaments.detached, t)
		}
		r.testaments[caller] = testaments
	}
	return &wamp.Yield{Request: msg.Request}
}

// testamentFlush removes all testaments for the invoking client. It takes an
// optional keyword argument "scope" that has the value "detached" or
// "destroyed".
func (r *realm) testamentFlush(msg *wamp.Invocation) wamp.Message {
	caller, ok := wamp.AsID(msg.Details["caller"])
	if !ok {
		return makeError(msg.Request, wamp.ErrInvalidArgument)
	}
	scope, ok := wamp.AsString(msg.ArgumentsKw["scope"])
	if !ok || scope == "" {
		scope = destroyedScope
	}
	if scope != destroyedScope && scope != detachedScope {
		return makeError(msg.Request, wamp.ErrInvalidArgument)
	}
	if r.debug {
		r.log.Println("Flushing", scope, "testaments for session", caller)
	}

	r.actionChan <- func() {
		testaments, ok := r.testaments[caller]
		if !ok {
			return
		}
		if scope == destroyedScope {
			testaments.destroyed = nil
		} else {
			testaments.detached = nil
		}
		if testaments.destroyed == nil && testaments.detached == nil {
			delete(r.testaments, caller)
			return
		}
		r.testaments[caller] = testaments
	}
	return &wamp.Yield{Request: msg.Request}
}

// testamentList returns a snapshot of every testament currently registered in
// this realm, across all sessions and both scopes. The WAMP spec offers no way
// to enumerate testaments (only add/flush), so this is an IronFlock extension
// for operational introspection — "which live sessions have a testament armed,
// and on what topic". Each entry is a dict:
//
//	{"session": <id>, "authid": <authid>, "authrole": <authrole>,
//	 "scope": "destroyed"|"detached", "topic": <uri>}
//
// authid/authrole are looked up from the still-attached session (testaments are
// removed when a session leaves, so the owner is normally present). The list is
// returned as positional arg[0], mirroring wamp.session.list.
func (r *realm) testamentList(msg *wamp.Invocation) wamp.Message {
	retChan := make(chan []wamp.Dict)
	r.actionChan <- func() {
		var out []wamp.Dict
		appendScope := func(sid wamp.ID, scope string, ts []testament) {
			if len(ts) == 0 {
				return
			}
			var authid, authrole interface{}
			if sess, ok := r.clients[sid]; ok {
				sess.Lock()
				authid = sess.Details["authid"]
				authrole = sess.Details["authrole"]
				sess.Unlock()
			}
			for i := range ts {
				out = append(out, wamp.Dict{
					"session":  sid,
					"authid":   authid,
					"authrole": authrole,
					"scope":    scope,
					"topic":    ts[i].topic,
				})
			}
		}
		for sid, bucket := range r.testaments {
			appendScope(sid, destroyedScope, bucket.destroyed)
			appendScope(sid, detachedScope, bucket.detached)
		}
		retChan <- out
	}
	list := <-retChan
	return &wamp.Yield{Request: msg.Request, Arguments: wamp.List{list}}
}

// cleanSessionDetails returns a dictionary that only contains allowed session
// details. transport.auth is never allowed, because the data in transport.auth
// may not be serializable and may expose auth information to session meta.
func (r *realm) cleanSessionDetails(details wamp.Dict) wamp.Dict {
	var clean wamp.Dict
	// If in strict mode, only include allowed values.
	if r.metaStrict {
		stdItems := []string{"session", "authid", "authrole", "authmethod", "authprovider", "transport"}

		clean = make(wamp.Dict, len(stdItems)+len(r.metaIncDetails))
		// Copy standard details.
		for _, k := range stdItems {
			if v, ok := details[k]; ok {
				clean[k] = v
			}
		}
		// Copy additional includes.
		for _, k := range r.metaIncDetails {
			if v, ok := details[k]; ok {
				clean[k] = v
			}
		}
	} else {
		// A copy, because the details can still be modified while the result
		// is on its way to a client.
		clean = maps.Clone(details)
	}

	// If there is no transport detail, all done.
	transDict := wamp.DictChild(details, "transport")
	if transDict == nil {
		return clean
	}

	// If transport detail does not have auth, then use transport as-is.
	authDict := wamp.DictChild(transDict, "auth")
	if authDict == nil {
		return clean
	}

	// If details.transport.auth exists, then provide version of transport
	// detail without auth.
	var altTrans wamp.Dict
	for n, v := range transDict {
		if n == "auth" {
			continue
		}
		if altTrans == nil {
			altTrans = wamp.Dict{}
		}
		altTrans[n] = v
	}
	clean["transport"] = altTrans

	return clean
}

// makeError returns a wamp.Error message with the given URI.
func makeError(req wamp.ID, uri wamp.URI) *wamp.Error {
	return &wamp.Error{
		Type:    wamp.INVOCATION,
		Request: req,
		Details: wamp.Dict{},
		Error:   uri,
	}
}

// makeGoodbye returns a wamp.Goodbye message with the reason and message.
func makeGoodbye(reason wamp.URI, message string) *wamp.Goodbye {
	if reason == wamp.URI("") {
		reason = wamp.CloseNormal
	}
	details := wamp.Dict{}
	if message != "" {
		details["message"] = message
	}
	return &wamp.Goodbye{
		Reason:  reason,
		Details: details,
	}
}

// killSession closes the session identified by session ID. The meta session
// cannot be closed.
func (r *realm) killSession(sid wamp.ID, reason wamp.URI, message string) error {
	goodbye := makeGoodbye(reason, message)
	errChan := make(chan error)
	r.actionChan <- func() {
		sess, ok := r.clients[sid]
		if !ok {
			errChan <- errors.New("no such session")
			return
		}
		sess.EndRecv(goodbye)
		close(errChan)
	}
	return <-errChan
}

// killSessionsFromRouter is killSessionsByDetail for callers outside the realm.
// They are not waited for when the realm closes, so hold closeLock to keep the
// realm goroutine running until the sessions are closed. Returns -1 if the
// realm is closed.
func (r *realm) killSessionsFromRouter(key, value string, reason wamp.URI, message string, exclude wamp.ID) int {
	r.closeLock.Lock()
	defer r.closeLock.Unlock()
	if r.closed {
		return -1
	}
	return r.killSessionsByDetail(key, value, reason, message, exclude)
}

// killSessionsByDetail closes all sessions that have a session detail that
// matches the key and value parameters specified. The meta session and any
// session specified in the exclude parameter are not closed.
func (r *realm) killSessionsByDetail(key, value string, reason wamp.URI, message string, exclude wamp.ID) int {
	goodbye := makeGoodbye(reason, message)
	retChan := make(chan int)
	r.actionChan <- func() {
		var kills int
		for sid, sess := range r.clients {
			if sid == exclude || sess == r.metaSess {
				continue
			}

			sess.Lock()
			val, ok := wamp.AsString(sess.Details[key])
			sess.Unlock()

			if !ok || val != value {
				continue
			}
			if sess.EndRecv(goodbye) {
				kills++
			}
		}
		retChan <- kills
	}
	return <-retChan
}

// killAllSessions closes all currently connected sessions in the caller's
// realm, except for the meta session and the session specified by the exclude
// parameter.
func (r *realm) killAllSessions(reason wamp.URI, message string, exclude wamp.ID) int {
	goodbye := makeGoodbye(reason, message)
	retChan := make(chan int)
	goodbye.Details["all"] = nil
	r.actionChan <- func() {
		var kills int
		for sid, sess := range r.clients {
			// Skip excluded session. MetaSession does not have a kill channel
			// so not need to explicitly exclude.
			if sid == exclude {
				continue
			}
			if sess.EndRecv(goodbye) {
				kills++
			}
		}
		retChan <- kills
	}
	return <-retChan
}

// modifySessionDetails takes a session and a wamp.Dict that specifies the
// changes to make to the session details.
//
// An item with a non-nil value in the delta wamp.Dict specifies adding or
// updating that item in the session details. An item with a nil value in the
// delta wamp.Dict specifies deleting that item from the session details.
func (r *realm) modifySessionDetails(sess *wamp.Session, delta wamp.Dict) {
	sess.Lock()
	defer sess.Unlock()

	for k, v := range delta {
		if v == nil {
			if r.debug {
				r.log.Println("Deleted", k, "from session details")
			}
			delete(sess.Details, k)
			continue
		}
		if r.debug {
			r.log.Println("Updated", k, "in session details")
		}
		sess.Details[k] = v
	}
}
