package wamp

// Consts for message options and option values.
const (
	// Message option keywords.
	OptAcknowledge     = "acknowledge"
	OptDiscloseCaller  = "disclose_caller"
	OptDiscloseMe      = "disclose_me"
	OptExcludeMe       = "exclude_me"
	OptInvoke          = "invoke"
	OptMatch           = "match"
	OptMessage         = "message"
	OptError           = "error"
	OptMode            = "mode"
	OptProcedure       = "procedure"
	OptProgress        = "progress"
	OptReason          = "reason"
	OptReceiveProgress = "receive_progress"
	OptTimeout         = "timeout"
	OptPPTScheme       = "ppt_scheme"
	OptPPTSerializer   = "ppt_serializer"
	OptPPTCipher       = "ppt_cipher"
	OptPPTKeyId        = "ppt_keyid"
	OptSticky          = "sticky"
	OptForwardTimeout  = "forward_timeout"
	OptForceReregister = "force_reregister"

	// OptTrace is a CALL option holding a dictionary that says what a call is
	// made for. The dealer copies it into the INVOCATION details; it is the
	// only option without a meaning to the router that reaches the callee. A
	// callee can trust it only as far as the router limits who may set it: an
	// Authorizer has to remove it from the CALL of every other session.
	OptTrace = "x_ironflock_trace"

	// Values for URI matching mode.
	MatchExact    = "exact"
	MatchPrefix   = "prefix"
	MatchWildcard = "wildcard"

	// Values for call cancel mode.
	CancelModeKill       = "kill"
	CancelModeKillNoWait = "killnowait"
	CancelModeSkip       = "skip"

	// Values for call invocation policy.
	InvokeSingle     = "single"
	InvokeRoundRobin = "roundrobin"
	InvokeRandom     = "random"
	InvokeFirst      = "first"
	InvokeLast       = "last"

	// Options for subscriber filtering.
	BlacklistKey = "exclude"
	WhitelistKey = "eligible"
)
