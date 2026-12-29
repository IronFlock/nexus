package router

import (
	"fmt"

	"github.com/ironflock/nexus/v3/wamp"
)

// pptOptionsToDetails copies the payload passthru options of a message to the
// details of the message that the router sends on. Each of them is a string,
// and the receiver needs all of them to read the payload. So if one has another
// type, nothing is copied and the error names it. A null option is not set.
func pptOptionsToDetails(options wamp.Dict, details wamp.Dict) error {
	names := [...]string{
		wamp.OptPPTScheme, wamp.OptPPTSerializer, wamp.OptPPTCipher, wamp.OptPPTKeyId,
	}
	for _, name := range names {
		val := options[name]
		if val == nil {
			continue
		}
		if _, ok := val.(string); !ok {
			return fmt.Errorf("invalid option %s: must be a string", name)
		}
	}
	for _, name := range names {
		if val := options[name]; val != nil {
			details[name] = val
		}
	}
	return nil
}
