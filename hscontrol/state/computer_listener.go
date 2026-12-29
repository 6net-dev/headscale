package state

import (
	"context"

	"github.com/juanfont/headscale/hscontrol/types"
)

// errNotAComputer refuses a registration from the computer listener. It is a
// [types.PAKError], so the client hears it as a failed registration.
const errNotAComputer = types.PAKError("not a computer's authkey")

// RegisterOption says what the head knows about the session a registration
// arrived on and the request itself cannot say.
type RegisterOption func(*registerOptions)

type registerOptions struct {
	// isComputer is set when the session came from the computer listener.
	isComputer func(types.NodeID) bool

	// abandoned says whether whoever sent the request has gone. Nil where
	// the registration did not arrive on a request.
	abandoned func() bool
}

// FromComputerListener marks a registration that arrived on a session from the
// computer listener, which may carry only a computer's own node. Gentility
// judges a key for a new node, and isComputer a node that already exists. The
// head asked isComputer before it handled the request, and it is asked again
// under the registration lock because the node may have been created since.
func FromComputerListener(isComputer func(types.NodeID) bool) RegisterOption {
	return func(o *registerOptions) { o.isComputer = isComputer }
}

// FromRequest gives a registration the context of the request it arrived on,
// which ends when the head sees that the sender has gone. It is not a deadline
// for the registration: only a re-registration under
// [pakReregisterUnanswered] asks it.
func FromRequest(ctx context.Context) RegisterOption {
	return func(o *registerOptions) {
		o.abandoned = func() bool { return ctx.Err() != nil }
	}
}

func newRegisterOptions(opts []RegisterOption) registerOptions {
	var o registerOptions
	for _, opt := range opts {
		opt(&o)
	}

	return o
}

func (o registerOptions) computerListener() bool {
	return o.isComputer != nil
}

// senderGone says whether nobody is left to hear the registration answered.
func (o registerOptions) senderGone() bool {
	return o.abandoned != nil && o.abandoned()
}

// refuses says whether the session may not carry a node that already exists.
func (o registerOptions) refuses(node types.NodeView) bool {
	return o.computerListener() && !o.isComputer(node.ID())
}
