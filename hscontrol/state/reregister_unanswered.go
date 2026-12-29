package state

import (
	"errors"
	"net/http"
	"net/url"
	"sync"
	"time"

	"github.com/juanfont/headscale/hscontrol/registry"
	"github.com/juanfont/headscale/hscontrol/types"
	"tailscale.com/types/key"
)

// maxUnansweredReregistrations is how many times one node may be given a new
// node key under [pakReregisterUnanswered] in one run of the head. Each one is
// a rotation, and on a head with a registry a rotation is a call to it, or two
// where the last got no answer ([unansweredCalls]), paid from the one budget
// every call the head makes is paid from.
const maxUnansweredReregistrations = 3

// pakReregisterUnanswered reports whether n is a node that pak made and that
// has not been heard from since, so that its machine may be given nodeKey in
// place of the node key it registered under, with the key it has already
// spent.
//
// The head commits a registration and then answers it. When the answer does
// not arrive the head holds a node and a spent key, and the device holds
// nothing it can use: the client makes a new node key for every login it
// tries, so what it sends next is a node key rotation, and a rotation asks for
// a valid key ([types.PreAuthKey.Validate]). A single-use key is never valid
// again, so the device could not register until somebody removed the node.
//
// Upstream headscale refuses here as well (pakReregister, juanfont/headscale
// aa2db8528), so this is a case this head accepts and upstream does not, not
// one upstream has since fixed. It is a pure function of the node, the key and
// the clock, as that one is, and all of these must hold:
//
//   - the key has not expired. First, so that an expired key is answered as
//     expired whatever else is true. A key that has been deleted is not found
//     at all, before this is asked;
//   - the node was made with this very key, and the key owns what it owned
//     then: its tags, or its user;
//   - the node key differs. Under its own node key a node needs no key;
//   - the node has not expired;
//   - nothing has been heard from the node. No map request of its has been
//     stored, which is what a zero disco key says: a registration carries no
//     disco key, and the first map request of any kind stores one. And no map
//     session has been opened for it since the head started.
//
// The last is what keeps this to a device that never had its answer. One that
// has connected holds its node key, and rotates it with a valid key as on
// upstream. The disco key is in the database and the sessions are counted in
// memory, so after a restart a device that had only ever sent map requests
// with a zero disco key would count as never heard from.
//
// A map request does not wait for the machine's registration lock, so the
// answer can be out of date by the time it is acted on. It is asked again
// before the rotation is recorded.
func pakReregisterUnanswered(
	n types.NodeView,
	pak *types.PreAuthKey,
	nodeKey key.NodePublic,
	now time.Time,
) bool {
	if !n.Valid() || pak == nil {
		return false
	}

	if pak.Expiration != nil && pak.Expiration.Before(now) {
		return false
	}

	if !n.AuthKeyID().Valid() || n.AuthKeyID().Get() != pak.ID {
		return false
	}

	if !pakOwnsAsItDid(n, pak) {
		return false
	}

	if n.NodeKey() == nodeKey {
		return false
	}

	expiry := n.Expiry()
	if expiry.Valid() && !expiry.Get().IsZero() && expiry.Get().Before(now) {
		return false
	}

	return n.DiscoKey().IsZero() && n.SessionEpoch() == 0 && n.ActiveSessions() == 0
}

// pakOwnsAsItDid reports whether pak would give n the owner n has: a tagged
// key a tagged node, and a user's key a node of that user.
func pakOwnsAsItDid(n types.NodeView, pak *types.PreAuthKey) bool {
	if pak.IsTagged() || n.IsTagged() {
		return pak.IsTagged() && n.IsTagged()
	}

	return pak.UserID != nil && n.UserID().Valid() && n.UserID().Get() == *pak.UserID
}

// unansweredReregistrations counts, for each node, the re-registrations
// [pakReregisterUnanswered] has let through in this run of the head. It is by
// node id and beside the nodes rather than a field of one, so that an attempt
// is counted whether or not it goes on to change the node: one the registry
// refuses has cost what the count is there to bound. One the registry did not
// judge is given back ([registryDidNotJudge]), so that a registry that is away
// for a moment does not use up what the device needs when it returns.
// Node ids are not given out twice, so a count is one node's.
//
// It is never pruned. It holds one small entry for each node that was ever
// let through, and it is empty again when the head starts.
type unansweredReregistrations struct {
	mu    sync.Mutex
	taken map[types.NodeID]int
}

// take counts one more for id and reports whether that is within
// [maxUnansweredReregistrations]. One that is not is not counted.
func (u *unansweredReregistrations) take(id types.NodeID) bool {
	u.mu.Lock()
	defer u.mu.Unlock()

	if u.taken[id] >= maxUnansweredReregistrations {
		return false
	}

	if u.taken == nil {
		u.taken = make(map[types.NodeID]int)
	}

	u.taken[id]++

	return true
}

// giveBack takes one off the count of id.
func (u *unansweredReregistrations) giveBack(id types.NodeID) {
	u.mu.Lock()
	defer u.mu.Unlock()

	if u.taken[id] > 0 {
		u.taken[id]--
	}
}

// registryDidNotJudge reports whether err says nothing of the rotation itself:
// the registry could not be reached, or answered 5xx, or answered 429, or was
// not asked because the head had no call left to make. Any other answer of the
// registry's is a refusal.
func registryDidNotJudge(err error) bool {
	if errors.Is(err, registry.ErrBusy) || errors.Is(err, registry.ErrRateLimited) {
		return true
	}

	_, unreached := errors.AsType[*url.Error](err)

	return unreached || answeredServerError(err)
}

// answeredServerError reports whether err is an answer of the registry's with a
// 5xx status.
func answeredServerError(err error) bool {
	status, ok := errors.AsType[*registry.StatusError](err)

	return ok && status.Status >= http.StatusInternalServerError
}
