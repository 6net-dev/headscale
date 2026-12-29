package state

import (
	"errors"
	"sync"
	"time"

	"github.com/juanfont/headscale/hscontrol/registry"
	"github.com/juanfont/headscale/hscontrol/types"
	"github.com/rs/zerolog/log"
	"tailscale.com/types/key"
)

const (
	// maxUnansweredCalls is how many calls [unansweredCalls] holds, of both
	// kinds together. Past it a call is not remembered, and nothing that is
	// remembered is dropped to make room for it.
	maxUnansweredCalls = 4096

	// maxUnansweredCallAge is how long a call is remembered after it was last
	// sent. A registration is remembered no longer than its pre-auth key
	// lasts.
	maxUnansweredCallAge = time.Hour

	// maxFailedResends is how many times in a row a rotation that is sent
	// again may be answered 5xx before it holds up the new one no longer, so
	// that a call that keeps failing does not stand in the way of the ones
	// after it. A registration has no such number: see
	// [State.recordRegistration].
	maxFailedResends = 3
)

// unansweredCalls remembers the registrations and rotations the registry may
// have recorded and the head did not keep.
//
// The head calls the registry from inside its own transaction and rolls back
// when the call gets no answer. The registry may have recorded it all the
// same, and then the two hold different node keys. What the device sends next
// is under another node key again, because the client makes a new one for each
// login it tries, and the registry refuses it: a rotation from a node key that
// is not the node's, or a registration of a bound key under a node key that is
// not the one it is bound to.
//
// The registry accepts a call it has recorded when it is sent again. So the
// head sends that one again first, and then moves the node from the node key it
// named to the one the device has now ([State.recordRegistration],
// [State.recordRotation]). A call the registry had not recorded is judged then,
// as any call is, and may be refused. Nothing is remembered of a call the
// registry refused or was never sent: see [mayBeRecorded].
//
// What is remembered decides nothing about who may register. It is read only
// for a request the head has already let through, and only for the same
// pre-auth key and the same machine, or the same node. A node is one machine's,
// so whichever key its machine presents, the rotation is that machine's own.
//
// It is in memory. A head that starts again has forgotten it.
type unansweredCalls struct {
	mu sync.Mutex

	// registrations is by pre-auth key id. The registry binds a key to one
	// machine, so there is one entry for a key, and the first machine keeps
	// it: another that presents the key cannot take its place.
	registrations map[uint64]unansweredRegistration

	// rotations is by the node, which the head holds under the node key it
	// had before any of them.
	rotations map[types.NodeID]unansweredRotation
}

// nodeKeyMove is one rotation as the registry is asked to record it. The zero
// value is none.
type nodeKeyMove struct {
	from, to key.NodePublic

	// failed is how many times in a row it was sent again and answered 5xx.
	failed int
}

func (m nodeKeyMove) isZero() bool { return m.to.IsZero() }

// unansweredRegistration is a registration of a node the head does not hold.
type unansweredRegistration struct {
	machine key.MachinePublic

	// nodeKey is the one the registry may have bound the pre-auth key to.
	nodeKey key.NodePublic

	// moved is the last rotation from there that may be recorded as well.
	// The head sends one where it registers a node key again on behalf of
	// a device that has another by now.
	moved nodeKeyMove

	until time.Time
}

// unansweredRotation is a rotation of a node the head holds.
type unansweredRotation struct {
	moved nodeKeyMove
	until time.Time
}

// registration is what is remembered for a pre-auth key and the machine that
// presents it.
func (u *unansweredCalls) registration(
	pak *types.PreAuthKey,
	machine key.MachinePublic,
	now time.Time,
) (unansweredRegistration, bool) {
	u.mu.Lock()
	defer u.mu.Unlock()

	e, ok := u.registrations[pak.ID]
	if !ok || e.machine != machine || !now.Before(e.until) {
		return unansweredRegistration{}, false
	}

	return e, true
}

// rotation is what is remembered for a node, and none where there is nothing.
func (u *unansweredCalls) rotation(id types.NodeID, now time.Time) nodeKeyMove {
	u.mu.Lock()
	defer u.mu.Unlock()

	e, ok := u.rotations[id]
	if !ok || !now.Before(e.until) {
		return nodeKeyMove{}
	}

	return e.moved
}

// rememberRegistration keeps e for pak. One with no node key is nothing to
// remember, and leaves what is there as it is.
func (u *unansweredCalls) rememberRegistration(
	pak *types.PreAuthKey,
	e unansweredRegistration,
	now time.Time,
) {
	if e.nodeKey.IsZero() {
		return
	}

	u.mu.Lock()
	defer u.mu.Unlock()

	u.sweep(now)

	held, ok := u.registrations[pak.ID]
	if ok && held.machine != e.machine {
		return
	}

	if !ok && u.full() {
		return
	}

	if u.registrations == nil {
		u.registrations = make(map[uint64]unansweredRegistration)
	}

	e.until = rememberedUntil(pak, now)
	u.registrations[pak.ID] = e
}

// rememberRotation keeps moved for a node. None leaves what is there as it is.
func (u *unansweredCalls) rememberRotation(id types.NodeID, moved nodeKeyMove, now time.Time) {
	if moved.isZero() {
		return
	}

	u.mu.Lock()
	defer u.mu.Unlock()

	u.sweep(now)

	if _, ok := u.rotations[id]; !ok && u.full() {
		return
	}

	if u.rotations == nil {
		u.rotations = make(map[types.NodeID]unansweredRotation)
	}

	u.rotations[id] = unansweredRotation{moved: moved, until: now.Add(maxUnansweredCallAge)}
}

// forgetRegistration drops what is remembered for a pre-auth key: the head
// has kept a node made with it.
func (u *unansweredCalls) forgetRegistration(preAuthKey uint64) {
	u.mu.Lock()
	defer u.mu.Unlock()

	delete(u.registrations, preAuthKey)
}

// forgetRotation drops what is remembered for a node: the head has kept a
// rotation of it, or has deleted it.
func (u *unansweredCalls) forgetRotation(id types.NodeID) {
	u.mu.Lock()
	defer u.mu.Unlock()

	delete(u.rotations, id)
}

// sweep drops what is out of date. Called with the lock held.
func (u *unansweredCalls) sweep(now time.Time) {
	for id, e := range u.registrations {
		if !now.Before(e.until) {
			delete(u.registrations, id)
		}
	}

	for id, e := range u.rotations {
		if !now.Before(e.until) {
			delete(u.rotations, id)
		}
	}
}

// full says whether there is no room for another, and logs it if so. Called
// with the lock held.
func (u *unansweredCalls) full() bool {
	if len(u.registrations)+len(u.rotations) < maxUnansweredCalls {
		return false
	}

	log.Warn().
		Int("calls", maxUnansweredCalls).
		Msg("as many unanswered registry calls are remembered as may be: this one is not, and its device may be refused when it tries again")

	return true
}

// rememberedUntil is when a registration made with pak stops being remembered.
// The device's next attempt with it is refused once the key has expired, so it
// is kept no longer than that.
func rememberedUntil(pak *types.PreAuthKey, now time.Time) time.Time {
	until := now.Add(maxUnansweredCallAge)
	if pak.Expiration != nil && pak.Expiration.Before(until) {
		return *pak.Expiration
	}

	return until
}

// notRecorded are the answers that say the registry did not record a call: its
// refusals, and the head's own word that the call was never sent.
var notRecorded = []error{
	registry.ErrBusy,
	registry.ErrRateLimited,
	registry.ErrUnauthorized,
	registry.ErrInvalidRequest,
	registry.ErrUnknownKey,
	registry.ErrUnknownNode,
	registry.ErrExpired,
	registry.ErrRefused,
	registry.ErrNotAComputer,
	registry.ErrCompromised,
}

// mayBeRecorded reports whether the registry may have recorded a call that was
// answered with err. It may unless it said that it did not, so a call is
// remembered when the registry could not be reached, when the time ran out,
// when the answer could not be read, and when it was a 5xx or any other status
// this head has no meaning for. It is remembered as well when the registry
// recorded the call and said so (err is nil), until the head has committed.
//
// A call taken for one that may be recorded when it was not is judged when it is
// sent again. If the registry records it, that has cost one more call. If it
// does not, a rotation is passed over and a registration stands in the way of
// the next with its pre-auth key: see [State.recordMoves] and
// [State.recordRegistration].
func mayBeRecorded(err error) bool {
	for _, answer := range notRecorded {
		if errors.Is(err, answer) {
			return false
		}
	}

	return true
}
