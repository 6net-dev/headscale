package state

import (
	"context"
	"encoding/json"
	"errors"
	"maps"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/juanfont/headscale/hscontrol/registry"
	"github.com/juanfont/headscale/hscontrol/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"tailscale.com/types/key"
)

// # A call the registry may have recorded and the head did not keep
//
// [fakeRegistry] answers what a test tells it to. These tests need one that
// remembers: what they are about is what the registry holds after a call
// whose answer was lost, and what it says to the next.

// fault is what happens to one call of a [strictRegistry].
type fault int

const (
	// answered: it is judged, and the head hears the answer.
	answered fault = iota
	// droppedAfter: it is judged, and the connection closes without an answer.
	droppedAfter
	// failedAfter: it is judged, and the head is answered 500.
	failedAfter
	// garbledAfter: it is judged, and the answer is 200 with half a body.
	garbledAfter
	// failedBefore: it is not judged, and the head is answered 503.
	failedBefore
	// limited: it is not judged, and the head is answered 429.
	limited
)

// enrollment is what the registry holds for one pre-auth key.
type enrollment struct {
	nodeKey, machine, headNodeID string
	// open is the node key its node has now.
	open               string
	compromised, ended bool
}

// strictRegistry keeps the registry's own rules for the two callbacks:
//
//   - a pre-auth key is bound by the first registration to a node key and a
//     machine key, and another of either is refused with 403, that time and
//     every time after;
//   - the same two again are accepted, and the node moves to the head node id
//     they come with;
//   - a head node id is one node's, and a registration that comes with
//     another's is refused with 409 and changes nothing;
//   - a rotation is recorded if it is from the node key the node has, accepted
//     if it is to it, and refused with 409 otherwise;
//   - a node that has ended is refused everything.
type strictRegistry struct {
	t      *testing.T
	server *httptest.Server

	mu          sync.Mutex
	enrollments map[string]*enrollment
	faults      []fault
	world       string

	// never is the status a call for a node key is answered with every time,
	// with nothing recorded.
	never map[string]int

	// sent is every call that arrived, in order: "register K1" and
	// "rotate K1 K2", with the names the test gave the node keys.
	sent  []string
	names map[string]string
}

func newStrictRegistry(t *testing.T) *strictRegistry {
	t.Helper()

	r := &strictRegistry{
		t:           t,
		enrollments: map[string]*enrollment{},
		names:       map[string]string{},
		world:       "null",
		never:       map[string]int{},
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/overlay/head/register", func(w http.ResponseWriter, req *http.Request) {
		var reg registry.Registration
		if !assert.NoError(t, json.NewDecoder(req.Body).Decode(&reg)) {
			return
		}

		r.mu.Lock()
		defer r.mu.Unlock()

		r.sent = append(r.sent, "register "+r.names[reg.NodeKey])
		r.answer(w, func() (int, string) {
			return r.register(reg), `{"node_id":"n","world":` + r.world + `}`
		})
	})
	mux.HandleFunc("/overlay/head/rotate", func(w http.ResponseWriter, req *http.Request) {
		var rot registry.Rotation
		if !assert.NoError(t, json.NewDecoder(req.Body).Decode(&rot)) {
			return
		}

		r.mu.Lock()
		defer r.mu.Unlock()

		r.sent = append(r.sent, "rotate "+r.names[rot.OldKey]+" "+r.names[rot.NewKey])
		r.answer(w, func() (int, string) { return r.rotate(rot), "" })
	})

	r.server = httptest.NewServer(mux)
	t.Cleanup(r.server.Close)

	return r
}

func (r *strictRegistry) answer(w http.ResponseWriter, judge func() (int, string)) {
	next := answered
	if len(r.faults) > 0 {
		next, r.faults = r.faults[0], r.faults[1:]
	}

	switch next {
	case failedBefore:
		w.WriteHeader(http.StatusServiceUnavailable)

		return
	case limited:
		w.WriteHeader(http.StatusTooManyRequests)

		return
	case answered, droppedAfter, failedAfter, garbledAfter:
	}

	status, body := judge()

	switch next {
	case droppedAfter:
		panic(http.ErrAbortHandler)
	case failedAfter:
		status, body = http.StatusInternalServerError, ""
	case garbledAfter:
		status, body = http.StatusOK, body[:len(body)/2]
	case answered, failedBefore, limited:
	}

	w.WriteHeader(status)

	if status == http.StatusOK {
		_, _ = w.Write([]byte(body))
	}
}

func (r *strictRegistry) register(reg registry.Registration) int {
	if status, ok := r.never[reg.NodeKey]; ok {
		return status
	}

	e := r.enrollments[reg.PreauthKeyID]

	taken := false
	for _, other := range r.enrollments {
		taken = taken || (other != e && other.headNodeID == reg.HeadNodeID)
	}

	if e == nil {
		if taken {
			return http.StatusConflict
		}

		r.enrollments[reg.PreauthKeyID] = &enrollment{
			nodeKey:    reg.NodeKey,
			machine:    reg.MachineKey,
			headNodeID: reg.HeadNodeID,
			open:       reg.NodeKey,
		}

		return http.StatusOK
	}

	if e.compromised || e.nodeKey != reg.NodeKey || e.machine != reg.MachineKey {
		e.compromised = true

		return http.StatusForbidden
	}

	if e.ended || taken {
		return http.StatusConflict
	}

	e.headNodeID = reg.HeadNodeID

	return http.StatusOK
}

func (r *strictRegistry) rotate(rot registry.Rotation) int {
	if status, ok := r.never[rot.NewKey]; ok {
		return status
	}

	for _, e := range r.enrollments {
		if e.headNodeID != rot.HeadNodeID {
			continue
		}

		switch {
		case e.ended:
			return http.StatusConflict
		case e.open == rot.NewKey:
			return http.StatusNoContent
		case e.open == rot.OldKey:
			e.open = rot.NewKey

			return http.StatusNoContent
		default:
			return http.StatusConflict
		}
	}

	return http.StatusNotFound
}

// next is what happens to the calls that come next, one each. Those after are
// answered.
func (r *strictRegistry) next(faults ...fault) {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.faults = faults
}

// calls is what has arrived since it was last asked.
func (r *strictRegistry) calls() []string {
	r.mu.Lock()
	defer r.mu.Unlock()

	sent := r.sent
	r.sent = nil

	return sent
}

func (r *strictRegistry) enrollment(pak *types.PreAuthKeyNew) enrollment {
	r.mu.Lock()
	defer r.mu.Unlock()

	e := r.enrollments[strconv.FormatUint(pak.ID, 10)]
	if e == nil {
		return enrollment{}
	}

	return *e
}

func (r *strictRegistry) end(pak *types.PreAuthKeyNew) {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.enrollments[strconv.FormatUint(pak.ID, 10)].ended = true
}

// nodeKey is a new node key, called name in [strictRegistry.calls].
func (r *strictRegistry) nodeKey(name string) key.NodePublic {
	r.mu.Lock()
	defer r.mu.Unlock()

	k := key.NewNode().Public()
	r.names[k.String()] = name

	return k
}

// remembering is a head that records with a [strictRegistry], and one user.
type remembering struct {
	s      *State
	r      *strictRegistry
	user   *types.User
	dbPath string
}

func newRemembering(t *testing.T) *remembering {
	t.Helper()

	h := &remembering{r: newStrictRegistry(t), dbPath: t.TempDir() + "/headscale.db"}
	h.start(t)
	h.user = h.s.CreateUserForTest("remembering-user")

	return h
}

func (h *remembering) start(t *testing.T) {
	t.Helper()

	s, err := NewState(persistTestConfig(h.dbPath))
	require.NoError(t, err)
	t.Cleanup(func() { _ = s.Close() })

	s.SetRegistryHook(NewRegistryHook(registry.New(h.r.server.URL, "test-bearer"), nil))
	h.s = s
}

func (h *remembering) preAuthKey(t *testing.T) *types.PreAuthKeyNew {
	t.Helper()

	pak, err := h.s.CreatePreAuthKey(
		h.user.TypedID(), false, false, new(time.Now().Add(10*time.Minute)), nil,
	)
	require.NoError(t, err)

	return pak
}

func (h *remembering) register(
	pak *types.PreAuthKeyNew,
	nodeKey key.NodePublic,
	machine key.MachinePublic,
) (types.NodeView, error) {
	node, _, err := h.s.HandleNodeFromPreAuthKey(registerRequest(pak, nodeKey), machine)

	return node, err
}

// requireAgree checks that the head and the registry hold the same node under
// nodeKey, and that the registry found no other node key with the pre-auth key.
func (h *remembering) requireAgree(
	t *testing.T,
	node types.NodeView,
	pak *types.PreAuthKeyNew,
	nodeKey key.NodePublic,
) {
	t.Helper()

	assertNodeKey(t, h.s, node.ID(), nodeKey)

	e := h.r.enrollment(pak)
	require.Equal(t, nodeKey.String(), e.open, "the registry has the node under another node key")
	require.Equal(t, registry.NodeID(node.ID().Uint64()), e.headNodeID)
	require.False(t, e.compromised)
}

func (h *remembering) remembered() int {
	h.s.calls.mu.Lock()
	defer h.s.calls.mu.Unlock()

	return len(h.s.calls.registrations) + len(h.s.calls.rotations)
}

func requirePAKError(t *testing.T, err error, want string) {
	t.Helper()

	pakErr, ok := errors.AsType[types.PAKError](err)
	require.True(t, ok, "want a refusal, got %v", err)
	require.Equal(t, want, pakErr.Error())
}

// lost is every way a call gets no answer the head can use.
var lost = map[string]fault{
	"recorded, and the connection closed": droppedAfter,
	"recorded, and answered 500":          failedAfter,
	"not recorded, and answered 503":      failedBefore,
}

// TestRegistrationUnansweredIsSentAgain: a first registration gets no answer,
// and the device tries again under a new node key. It is registered, whether
// or not the registry had recorded the first.
func TestRegistrationUnansweredIsSentAgain(t *testing.T) {
	ways := maps.Clone(lost)
	ways["recorded, and the answer cut short"] = garbledAfter

	for name, way := range ways {
		t.Run(name, func(t *testing.T) {
			h := newRemembering(t)
			pak, machine := h.preAuthKey(t), key.NewMachine().Public()

			h.r.next(way)

			_, err := h.register(pak, h.r.nodeKey("K1"), machine)
			require.Error(t, err)
			assertNoNodes(t, h.s)
			require.Equal(t, []string{"register K1"}, h.r.calls())
			require.Equal(t, 1, h.remembered())

			second := h.r.nodeKey("K2")

			node, err := h.register(pak, second, machine)
			require.NoError(t, err)
			require.Equal(t, []string{"register K1", "rotate K1 K2"}, h.r.calls())

			h.requireAgree(t, node, pak, second)
			assert.Equal(t, 1, h.s.ListNodes().Len())
			assert.Zero(t, h.remembered(), "it is forgotten once the head has kept the node")

			spent, err := h.s.GetPreAuthKey(pak.Key)
			require.NoError(t, err)
			assert.True(t, spent.Used)
		})
	}
}

// TestRegistrationUnansweredUnderTheSameNodeKey: a device that kept its node
// key is registered with one call, as it was before.
func TestRegistrationUnansweredUnderTheSameNodeKey(t *testing.T) {
	h := newRemembering(t)
	pak, machine, first := h.preAuthKey(t), key.NewMachine().Public(), h.r.nodeKey("K1")

	h.r.next(droppedAfter)

	_, err := h.register(pak, first, machine)
	require.Error(t, err)

	node, err := h.register(pak, first, machine)
	require.NoError(t, err)
	require.Equal(t, []string{"register K1", "register K1"}, h.r.calls())
	h.requireAgree(t, node, pak, first)
}

// TestRegistrationUnansweredManyTimes: each call of the sequence is lost in
// its turn, and the device has another node key every time. The registration
// is always sent under the first, and the rotation that may be recorded is
// the only one sent again.
func TestRegistrationUnansweredManyTimes(t *testing.T) {
	for name, way := range lost {
		t.Run(name, func(t *testing.T) {
			h := newRemembering(t)
			pak, machine := h.preAuthKey(t), key.NewMachine().Public()

			steps := []struct {
				nodeKey string
				faults  []fault
				calls   []string
			}{
				{"K1", []fault{way}, []string{"register K1"}},
				{"K2", []fault{way}, []string{"register K1"}},
				{"K3", []fault{answered, way}, []string{"register K1", "rotate K1 K3"}},
				{"K4", []fault{way}, []string{"register K1"}},
				{"K5", []fault{answered, way}, []string{"register K1", "rotate K1 K3"}},
				{
					"K6",
					[]fault{answered, answered, limited},
					[]string{"register K1", "rotate K1 K3", "rotate K3 K6"},
				},
				{
					"K7",
					[]fault{answered, answered, way},
					[]string{"register K1", "rotate K1 K3", "rotate K3 K7"},
				},
			}

			for _, step := range steps {
				h.r.next(step.faults...)

				_, err := h.register(pak, h.r.nodeKey(step.nodeKey), machine)
				require.Error(t, err, step.nodeKey)
				require.Equal(t, step.calls, h.r.calls(), step.nodeKey)
				require.Equal(t, 1, h.remembered(), "one entry, however many attempts")
				assertNoNodes(t, h.s)
			}

			last := h.r.nodeKey("K8")

			node, err := h.register(pak, last, machine)
			require.NoError(t, err)
			require.Equal(t,
				[]string{"register K1", "rotate K3 K7", "rotate K7 K8"}, h.r.calls())
			h.requireAgree(t, node, pak, last)
			assert.Zero(t, h.remembered())
		})
	}
}

// TestRotationUnansweredIsSentAgain: the head kept a registration the device
// never heard answered, and the rotation of the device's next attempt gets no
// answer. The attempt after that is let through, whether or not the registry
// had recorded the rotation.
func TestRotationUnansweredIsSentAgain(t *testing.T) {
	for name, way := range lost {
		t.Run(name, func(t *testing.T) {
			h := newRemembering(t)
			pak, machine, first := h.preAuthKey(t), key.NewMachine().Public(), h.r.nodeKey("K1")

			node, err := h.register(pak, first, machine)
			require.NoError(t, err)
			require.Zero(t, h.remembered())
			h.r.calls()

			h.r.next(way)

			_, err = h.register(pak, h.r.nodeKey("K2"), machine)
			require.Error(t, err)
			assertNodeKey(t, h.s, node.ID(), first)
			require.Equal(t, []string{"rotate K1 K2"}, h.r.calls())

			// The one sent again is answered, and the new one is not.
			h.r.next(answered, way)

			_, err = h.register(pak, h.r.nodeKey("K3"), machine)
			require.Error(t, err)
			assertNodeKey(t, h.s, node.ID(), first)
			require.Equal(t, []string{"rotate K1 K2", "rotate K2 K3"}, h.r.calls())
			require.Equal(t, 1, h.remembered())

			last := h.r.nodeKey("K4")

			_, err = h.register(pak, last, machine)
			require.NoError(t, err)
			require.Equal(t, []string{"rotate K2 K3", "rotate K3 K4"}, h.r.calls())
			h.requireAgree(t, node, pak, last)
			assert.Zero(t, h.remembered())
		})
	}
}

// TestRotationUnansweredToTheSameNodeKey: the device asks again under the node
// key that got no answer, and one call is enough.
func TestRotationUnansweredToTheSameNodeKey(t *testing.T) {
	h := newRemembering(t)
	pak, machine := h.preAuthKey(t), key.NewMachine().Public()

	node, err := h.register(pak, h.r.nodeKey("K1"), machine)
	require.NoError(t, err)

	second := h.r.nodeKey("K2")

	h.r.next(droppedAfter)

	_, err = h.register(pak, second, machine)
	require.Error(t, err)
	h.r.calls()

	_, err = h.register(pak, second, machine)
	require.NoError(t, err)
	require.Equal(t, []string{"rotate K1 K2"}, h.r.calls())
	h.requireAgree(t, node, pak, second)
}

// TestUnansweredSentAgainAndRefused: the registry refuses the call it is sent
// again, and would refuse any other. The device is told as it is of any
// refusal, nothing is written, and the next attempt goes the same way. For a
// registration it is the only call made. A refused rotation uses one of the
// node's three.
func TestUnansweredSentAgainAndRefused(t *testing.T) {
	t.Run("a registration", func(t *testing.T) {
		h := newRemembering(t)
		pak, machine := h.preAuthKey(t), key.NewMachine().Public()

		h.r.next(droppedAfter)

		_, err := h.register(pak, h.r.nodeKey("K1"), machine)
		require.Error(t, err)

		h.r.end(pak)
		h.r.calls()

		for _, name := range []string{"K2", "K3"} {
			_, err = h.register(pak, h.r.nodeKey(name), machine)
			requirePAKError(t, err, "registration refused by the registry")
			require.Equal(t, []string{"register K1"}, h.r.calls())
			assertNoNodes(t, h.s)
		}

		assert.False(t, h.r.enrollment(pak).compromised,
			"the registry was not shown a node key it does not know")
	})

	t.Run("a rotation", func(t *testing.T) {
		h := newRemembering(t)
		pak, machine, first := h.preAuthKey(t), key.NewMachine().Public(), h.r.nodeKey("K1")

		node, err := h.register(pak, first, machine)
		require.NoError(t, err)

		h.r.next(droppedAfter)

		_, err = h.register(pak, h.r.nodeKey("K2"), machine)
		require.Error(t, err)

		h.r.end(pak)
		h.r.calls()

		for range maxUnansweredReregistrations {
			_, err = h.register(pak, h.r.nodeKey("K3"), machine)
			requirePAKError(t, err, "node key rotation refused by the registry")
			require.Equal(t, []string{"rotate K1 K2", "rotate K1 K3"}, h.r.calls())
			assertNodeKey(t, h.s, node.ID(), first)
		}

		_, err = h.register(pak, h.r.nodeKey("K4"), machine)
		requireAlreadyUsed(t, err)
		require.Empty(t, h.r.calls())
	})
}

// TestUnansweredIsUsedForNoOther: a registration that is remembered is used for
// the machine and the pre-auth key it was sent for, and a rotation for the
// node, whichever key its machine presents.
func TestUnansweredIsUsedForNoOther(t *testing.T) {
	// lose registers a machine that gets no answer, under "K1".
	lose := func(t *testing.T) (*remembering, *types.PreAuthKeyNew, key.MachinePublic) {
		t.Helper()

		h := newRemembering(t)
		pak, machine := h.preAuthKey(t), key.NewMachine().Public()

		h.r.next(failedBefore)

		_, err := h.register(pak, h.r.nodeKey("K1"), machine)
		require.Error(t, err)
		h.r.calls()

		return h, pak, machine
	}

	t.Run("another machine with the key", func(t *testing.T) {
		h, pak, machine := lose(t)

		// It gets no answer either, and does not take the first
		// machine's place.
		h.r.next(failedBefore)

		_, err := h.register(pak, h.r.nodeKey("S1"), key.NewMachine().Public())
		require.Error(t, err)
		require.Equal(t, []string{"register S1"}, h.r.calls())
		require.Equal(t, 1, h.remembered())

		last := h.r.nodeKey("K2")

		node, err := h.register(pak, last, machine)
		require.NoError(t, err)
		require.Equal(t, []string{"register K1", "rotate K1 K2"}, h.r.calls())
		h.requireAgree(t, node, pak, last)
	})

	t.Run("another machine, and the key is bound", func(t *testing.T) {
		h := newRemembering(t)
		pak := h.preAuthKey(t)

		h.r.next(droppedAfter)

		_, err := h.register(pak, h.r.nodeKey("K1"), key.NewMachine().Public())
		require.Error(t, err)
		h.r.calls()

		_, err = h.register(pak, h.r.nodeKey("S1"), key.NewMachine().Public())
		requirePAKError(t, err, "authkey is bound to a different machine")
		require.Equal(t, []string{"register S1"}, h.r.calls())
	})

	t.Run("the machine with another key", func(t *testing.T) {
		h, _, machine := lose(t)
		other, second := h.preAuthKey(t), h.r.nodeKey("K2")

		node, err := h.register(other, second, machine)
		require.NoError(t, err)
		require.Equal(t, []string{"register K2"}, h.r.calls())
		h.requireAgree(t, node, other, second)
	})

	t.Run("a rotation, with another key", func(t *testing.T) {
		h := newRemembering(t)
		pak, machine := h.preAuthKey(t), key.NewMachine().Public()

		node, err := h.register(pak, h.r.nodeKey("K1"), machine)
		require.NoError(t, err)

		h.r.next(droppedAfter)

		_, err = h.register(pak, h.r.nodeKey("K2"), machine)
		require.Error(t, err)
		h.r.calls()

		// The second key's gets no answer either, and the rotation of the
		// first key's attempt is not lost for it.
		second := h.preAuthKey(t)

		h.r.next(answered, droppedAfter)

		_, err = h.register(second, h.r.nodeKey("K3"), machine)
		require.Error(t, err)
		require.Equal(t, []string{"rotate K1 K2", "rotate K2 K3"}, h.r.calls())
		require.Equal(t, 1, h.remembered())

		last := h.r.nodeKey("K4")

		_, err = h.register(pak, last, machine)
		require.NoError(t, err)
		require.Equal(t, []string{"rotate K2 K3", "rotate K3 K4"}, h.r.calls())
		h.requireAgree(t, node, pak, last)
	})

	t.Run("a rotation, with a key that is not let through", func(t *testing.T) {
		h := newRemembering(t)
		pak, machine, first := h.preAuthKey(t), key.NewMachine().Public(), h.r.nodeKey("K1")

		node, err := h.register(pak, first, machine)
		require.NoError(t, err)

		h.r.next(droppedAfter)

		_, err = h.register(pak, h.r.nodeKey("K2"), machine)
		require.Error(t, err)

		expired, spent := h.preAuthKey(t), h.preAuthKey(t)
		require.NoError(t, h.s.ExpirePreAuthKey(expired.ID))

		_, err = h.register(spent, h.r.nodeKey("L1"), key.NewMachine().Public())
		require.NoError(t, err)
		h.r.calls()

		_, err = h.register(expired, h.r.nodeKey("K3"), machine)
		requirePAKError(t, err, "authkey expired")

		_, err = h.register(spent, h.r.nodeKey("K3"), machine)
		requireAlreadyUsed(t, err)

		require.Empty(t, h.r.calls(), "the registry is asked nothing")
		require.Equal(t, 1, h.remembered())
		assertNodeKey(t, h.s, node.ID(), first)
	})

	t.Run("a rotation of another node", func(t *testing.T) {
		h := newRemembering(t)
		pak, other := h.preAuthKey(t), h.preAuthKey(t)
		machine, otherMachine := key.NewMachine().Public(), key.NewMachine().Public()

		_, err := h.register(pak, h.r.nodeKey("K1"), machine)
		require.NoError(t, err)

		otherNode, err := h.register(other, h.r.nodeKey("L1"), otherMachine)
		require.NoError(t, err)

		h.r.next(droppedAfter)

		_, err = h.register(pak, h.r.nodeKey("K2"), machine)
		require.Error(t, err)
		h.r.calls()

		last := h.r.nodeKey("L2")

		_, err = h.register(other, last, otherMachine)
		require.NoError(t, err)
		require.Equal(t, []string{"rotate L1 L2"}, h.r.calls())
		h.requireAgree(t, otherNode, other, last)
		assert.Equal(t, 1, h.remembered(), "the first node's is still there")
	})
}

// TestUnansweredThatIsNeverRecorded: the registry answers the call that is
// remembered 5xx every time. A registration is all that is sent with its
// pre-auth key, and another key clears it. A rotation is passed over the third
// time it is sent again: the new one is sent without it, and is recorded.
func TestUnansweredThatIsNeverRecorded(t *testing.T) {
	require.Equal(t, 3, maxFailedResends, "docs/registry-mode.md says how many")

	t.Run("a registration", func(t *testing.T) {
		h := newRemembering(t)
		pak, machine, first := h.preAuthKey(t), key.NewMachine().Public(), h.r.nodeKey("K1")

		h.r.never[first.String()] = http.StatusInternalServerError

		_, err := h.register(pak, first, machine)
		require.Error(t, err)
		h.r.calls()

		for range 2 * maxFailedResends {
			_, err = h.register(pak, h.r.nodeKey("KX"), machine)
			require.Error(t, err)
			require.Equal(t, []string{"register K1"}, h.r.calls())
			require.Equal(t, 1, h.remembered())
			assertNoNodes(t, h.s)
		}

		other, last := h.preAuthKey(t), h.r.nodeKey("K2")

		node, err := h.register(other, last, machine)
		require.NoError(t, err)
		require.Equal(t, []string{"register K2"}, h.r.calls())
		h.requireAgree(t, node, other, last)
	})

	t.Run("a rotation", func(t *testing.T) {
		h := newRemembering(t)
		pak, machine, first := h.preAuthKey(t), key.NewMachine().Public(), h.r.nodeKey("K1")

		node, err := h.register(pak, first, machine)
		require.NoError(t, err)
		h.r.calls()

		second := h.r.nodeKey("K2")
		h.r.never[second.String()] = http.StatusInternalServerError

		for _, nodeKey := range []key.NodePublic{second, h.r.nodeKey("K3"), h.r.nodeKey("K4")} {
			_, err = h.register(pak, nodeKey, machine)
			require.Error(t, err)
			require.Equal(t, []string{"rotate K1 K2"}, h.r.calls())
			assertNodeKey(t, h.s, node.ID(), first)
		}

		// To the node key it names it is the same call, and is sent once.
		_, err = h.register(pak, second, machine)
		require.Error(t, err)
		require.Equal(t, []string{"rotate K1 K2"}, h.r.calls())

		last := h.r.nodeKey("K5")

		_, err = h.register(pak, last, machine)
		require.NoError(t, err)
		require.Equal(t, []string{"rotate K1 K2", "rotate K1 K5"}, h.r.calls())
		h.requireAgree(t, node, pak, last)
		assert.Zero(t, h.remembered())
	})

	t.Run("a rotation of a node being registered", func(t *testing.T) {
		h := newRemembering(t)
		pak, machine := h.preAuthKey(t), key.NewMachine().Public()

		h.r.next(droppedAfter)

		_, err := h.register(pak, h.r.nodeKey("K1"), machine)
		require.Error(t, err)
		h.r.calls()

		second := h.r.nodeKey("K2")
		h.r.never[second.String()] = http.StatusInternalServerError

		for _, nodeKey := range []key.NodePublic{second, h.r.nodeKey("K3"), h.r.nodeKey("K4")} {
			_, err = h.register(pak, nodeKey, machine)
			require.Error(t, err)
			require.Equal(t, []string{"register K1", "rotate K1 K2"}, h.r.calls())
		}

		last := h.r.nodeKey("K5")

		node, err := h.register(pak, last, machine)
		require.NoError(t, err)
		require.Equal(t, []string{"register K1", "rotate K1 K2", "rotate K1 K5"}, h.r.calls())
		h.requireAgree(t, node, pak, last)
	})
}

// TestRegistrationIsNeverPassedOver: a key is registered under one node key,
// whatever becomes of the calls after it, so the registry never finds a second
// with it.
func TestRegistrationIsNeverPassedOver(t *testing.T) {
	type step struct {
		nodeKey string
		faults  []fault
		calls   []string
	}

	tests := []struct {
		name  string
		steps []step
		// last is the node key of the attempt that is answered.
		last  string
		calls []string
	}{
		{
			name: "accepted once in between, and the rotation after it failed",
			steps: []step{
				{"K1", []fault{droppedAfter}, []string{"register K1"}},
				{"K2", []fault{failedBefore}, []string{"register K1"}},
				{"K3", []fault{failedBefore}, []string{"register K1"}},
				{"K4", []fault{answered, failedBefore}, []string{"register K1", "rotate K1 K4"}},
				{"K5", []fault{failedBefore}, []string{"register K1"}},
			},
			last:  "K6",
			calls: []string{"register K1", "rotate K1 K4", "rotate K4 K6"},
		},
		{
			name: "recorded, and the device keeps its second node key",
			steps: []step{
				{"K1", []fault{droppedAfter}, []string{"register K1"}},
				{"K2", []fault{failedBefore}, []string{"register K1"}},
				{"K2", []fault{failedBefore}, []string{"register K1"}},
				{"K2", []fault{failedBefore}, []string{"register K1"}},
			},
			last:  "K2",
			calls: []string{"register K1", "rotate K1 K2"},
		},
		{
			name: "not recorded, and the device keeps its second node key",
			steps: []step{
				{"K1", []fault{failedBefore}, []string{"register K1"}},
				{"K2", []fault{failedBefore}, []string{"register K1"}},
				{"K2", []fault{failedBefore}, []string{"register K1"}},
				{"K2", []fault{failedBefore, droppedAfter}, []string{"register K1"}},
			},
			last:  "K2",
			calls: []string{"register K1", "rotate K1 K2"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			h := newRemembering(t)
			pak, machine := h.preAuthKey(t), key.NewMachine().Public()

			nodeKeys := map[string]key.NodePublic{}
			nodeKey := func(name string) key.NodePublic {
				if _, ok := nodeKeys[name]; !ok {
					nodeKeys[name] = h.r.nodeKey(name)
				}

				return nodeKeys[name]
			}

			for i, step := range tt.steps {
				h.r.next(step.faults...)

				_, err := h.register(pak, nodeKey(step.nodeKey), machine)
				require.Error(t, err, i)
				require.Equal(t, step.calls, h.r.calls(), i)
				require.False(t, h.r.enrollment(pak).compromised, i)
			}

			h.r.next()

			node, err := h.register(pak, nodeKey(tt.last), machine)
			require.NoError(t, err)
			require.Equal(t, tt.calls, h.r.calls())
			h.requireAgree(t, node, pak, nodeKey(tt.last))
			assert.Zero(t, h.remembered())
		})
	}
}

// TestUnansweredWhileTheRegistryFails: the registry recorded a call whose answer
// was lost, and answers 5xx to everything for a while, however many attempts
// the device makes in it. The call is still remembered when it is back.
func TestUnansweredWhileTheRegistryFails(t *testing.T) {
	// fail makes six attempts that are answered 503, and checks that anew, if
	// there is one, is sent as well from the third.
	fail := func(
		t *testing.T, h *remembering, pak *types.PreAuthKeyNew, machine key.MachinePublic,
		again, anew string,
	) {
		t.Helper()

		for attempt := 1; attempt <= 6; attempt++ {
			want := []string{again}
			if anew != "" && attempt >= maxFailedResends {
				want = append(want, anew)
			}

			h.r.next(failedBefore, failedBefore)

			_, err := h.register(pak, h.r.nodeKey("KX"), machine)
			require.Error(t, err)
			require.Equal(t, want, h.r.calls())
			require.Equal(t, 1, h.remembered())
		}

		h.r.next()
	}

	t.Run("a registration", func(t *testing.T) {
		h := newRemembering(t)
		pak, machine := h.preAuthKey(t), key.NewMachine().Public()

		h.r.next(droppedAfter)

		_, err := h.register(pak, h.r.nodeKey("K1"), machine)
		require.Error(t, err)
		h.r.calls()

		fail(t, h, pak, machine, "register K1", "")

		last := h.r.nodeKey("K2")

		node, err := h.register(pak, last, machine)
		require.NoError(t, err)
		require.Equal(t, []string{"register K1", "rotate K1 K2"}, h.r.calls())
		h.requireAgree(t, node, pak, last)
	})

	t.Run("a rotation", func(t *testing.T) {
		h := newRemembering(t)
		pak, machine := h.preAuthKey(t), key.NewMachine().Public()

		node, err := h.register(pak, h.r.nodeKey("K1"), machine)
		require.NoError(t, err)

		h.r.next(droppedAfter)

		_, err = h.register(pak, h.r.nodeKey("K2"), machine)
		require.Error(t, err)
		h.r.calls()

		fail(t, h, pak, machine, "rotate K1 K2", "rotate K1 KX")

		last := h.r.nodeKey("K3")

		_, err = h.register(pak, last, machine)
		require.NoError(t, err)
		require.Equal(t, []string{"rotate K1 K2", "rotate K2 K3"}, h.r.calls())
		h.requireAgree(t, node, pak, last)
	})

	// Only a 5xx counts, only those in a row, and only where that is the
	// answer the new call is sent after.
	t.Run("or has no call to spare", func(t *testing.T) {
		h := newRemembering(t)
		pak, machine := h.preAuthKey(t), key.NewMachine().Public()

		node, err := h.register(pak, h.r.nodeKey("K1"), machine)
		require.NoError(t, err)

		h.r.next(droppedAfter)

		_, err = h.register(pak, h.r.nodeKey("K2"), machine)
		require.Error(t, err)
		h.r.calls()

		for _, way := range []fault{
			limited, limited, limited, limited,
			failedBefore, failedBefore, limited, limited,
			failedBefore, failedBefore, limited,
		} {
			h.r.next(way)

			_, err = h.register(pak, h.r.nodeKey("KX"), machine)
			require.Error(t, err)
			require.Equal(t, []string{"rotate K1 K2"}, h.r.calls())
		}

		last := h.r.nodeKey("K3")

		_, err = h.register(pak, last, machine)
		require.NoError(t, err)
		h.requireAgree(t, node, pak, last)
	})

	// The registry has the rotation: it is not passed over for one 5xx because
	// it had two before it was accepted.
	t.Run("and accepts the call in between", func(t *testing.T) {
		h := newRemembering(t)
		pak, machine := h.preAuthKey(t), key.NewMachine().Public()

		node, err := h.register(pak, h.r.nodeKey("K1"), machine)
		require.NoError(t, err)

		h.r.next(droppedAfter)

		_, err = h.register(pak, h.r.nodeKey("K2"), machine)
		require.Error(t, err)
		h.r.calls()

		again := []string{"rotate K1 K2"}

		for i, step := range []struct {
			faults []fault
			calls  []string
		}{
			{[]fault{failedBefore}, again},
			{[]fault{failedBefore}, again},
			{[]fault{answered, limited}, []string{"rotate K1 K2", "rotate K2 KX"}},
			{[]fault{failedBefore}, again},
		} {
			h.r.next(step.faults...)

			_, err = h.register(pak, h.r.nodeKey("KX"), machine)
			require.Error(t, err, i)
			require.Equal(t, step.calls, h.r.calls(), i)
		}

		last := h.r.nodeKey("K3")

		_, err = h.register(pak, last, machine)
		require.NoError(t, err)
		require.Equal(t, []string{"rotate K1 K2", "rotate K2 K3"}, h.r.calls())
		h.requireAgree(t, node, pak, last)
	})

	// The node key before the one it was sent for is not taken for the
	// registry's: it may hold either.
	t.Run("and the device goes back a node key", func(t *testing.T) {
		h := newRemembering(t)
		pak, machine, first := h.preAuthKey(t), key.NewMachine().Public(), h.r.nodeKey("K1")

		node, err := h.register(pak, first, machine)
		require.NoError(t, err)

		second := h.r.nodeKey("K2")

		h.r.next(droppedAfter)

		_, err = h.register(pak, second, machine)
		require.Error(t, err)

		h.r.next(answered, droppedAfter)

		_, err = h.register(pak, h.r.nodeKey("K3"), machine)
		require.Error(t, err)
		h.r.calls()

		for range maxFailedResends + 1 {
			h.r.next(failedBefore)

			_, err = h.register(pak, second, machine)
			require.Error(t, err)
			require.Equal(t, []string{"rotate K2 K3"}, h.r.calls())
			assertNodeKey(t, h.s, node.ID(), first)
		}
	})
}

// TestUnansweredRegistrationWhoseIDIsTaken: the registry refuses the
// registration it is sent again because it has another node under the id. The
// next attempt has another id, and sends the same one again.
func TestUnansweredRegistrationWhoseIDIsTaken(t *testing.T) {
	h := newRemembering(t)
	pak, machine := h.preAuthKey(t), key.NewMachine().Public()

	h.r.next(droppedAfter)

	_, err := h.register(pak, h.r.nodeKey("K1"), machine)
	require.Error(t, err)
	h.r.calls()

	h.r.mu.Lock()
	h.r.enrollments["of another node"] = &enrollment{headNodeID: registry.NodeID(2)}
	h.r.mu.Unlock()

	_, err = h.register(pak, h.r.nodeKey("K2"), machine)
	requirePAKError(t, err, "registration refused by the registry")
	require.Equal(t, []string{"register K1"}, h.r.calls())
	require.Equal(t, 1, h.remembered())

	last := h.r.nodeKey("K3")

	node, err := h.register(pak, last, machine)
	require.NoError(t, err)
	require.Equal(t, types.NodeID(3), node.ID())
	require.Equal(t, []string{"register K1", "rotate K1 K3"}, h.r.calls())
	h.requireAgree(t, node, pak, last)
}

// TestUnansweredRotationThatIsRefused: the registry never had the rotation, and
// refuses it when it is sent again. The new one is sent in the same write, and
// is the one remembered if it gets no answer.
func TestUnansweredRotationThatIsRefused(t *testing.T) {
	for _, unanswered := range []bool{false, true} {
		t.Run(strconv.FormatBool(unanswered), func(t *testing.T) {
			h := newRemembering(t)
			pak, machine := h.preAuthKey(t), key.NewMachine().Public()

			node, err := h.register(pak, h.r.nodeKey("K1"), machine)
			require.NoError(t, err)

			second := h.r.nodeKey("K2")
			h.r.never[second.String()] = http.StatusConflict

			h.r.next(failedBefore)

			_, err = h.register(pak, second, machine)
			require.Error(t, err)
			require.Equal(t, 1, h.remembered())
			h.r.calls()

			last, want := h.r.nodeKey("K3"), []string{"rotate K1 K2", "rotate K1 K3"}

			if unanswered {
				h.r.next(answered, droppedAfter)

				_, err = h.register(pak, last, machine)
				require.Error(t, err)
				require.Equal(t, want, h.r.calls())

				last, want = h.r.nodeKey("K4"), []string{"rotate K1 K3", "rotate K3 K4"}
			}

			_, err = h.register(pak, last, machine)
			require.NoError(t, err)
			require.Equal(t, want, h.r.calls())
			h.requireAgree(t, node, pak, last)
			assert.Zero(t, h.remembered())
		})
	}
}

// TestUnansweredRotationThatIsRefusedAfterAnother: the registry has a rotation
// the head did not keep, and refuses the one after it. The new one is sent from
// the node key the registry has, and not from the one the head has.
func TestUnansweredRotationThatIsRefusedAfterAnother(t *testing.T) {
	h := newRemembering(t)
	pak, machine, first := h.preAuthKey(t), key.NewMachine().Public(), h.r.nodeKey("K1")

	node, err := h.register(pak, first, machine)
	require.NoError(t, err)

	h.r.next(droppedAfter)

	_, err = h.register(pak, h.r.nodeKey("K2"), machine)
	require.Error(t, err)
	h.r.calls()

	third := h.r.nodeKey("K3")

	h.r.next(answered, failedBefore)

	_, err = h.register(pak, third, machine)
	require.Error(t, err)
	require.Equal(t, []string{"rotate K1 K2", "rotate K2 K3"}, h.r.calls())
	assertNodeKey(t, h.s, node.ID(), first)

	h.r.never[third.String()] = http.StatusConflict

	last := h.r.nodeKey("K4")

	_, err = h.register(pak, last, machine)
	require.NoError(t, err)
	require.Equal(t, []string{"rotate K2 K3", "rotate K2 K4"}, h.r.calls())
	h.requireAgree(t, node, pak, last)
	assert.Zero(t, h.remembered())
}

// TestUnansweredWhenTheCommitFails: the registry recorded a call and said so,
// and the head's commit then fails. The call is remembered like one that had
// no answer, and the next attempt is let through.
func TestUnansweredWhenTheCommitFails(t *testing.T) {
	t.Run("a registration", func(t *testing.T) {
		h := newRemembering(t)
		pak, machine := h.preAuthKey(t), key.NewMachine().Public()

		mend := failCommits(t, h.s, "INSERT")

		_, err := h.register(pak, h.r.nodeKey("K1"), machine)
		require.ErrorContains(t, err, "FOREIGN KEY")
		mend()

		assertNoNodes(t, h.s)
		require.Equal(t, []string{"register K1"}, h.r.calls())
		require.Equal(t, 1, h.remembered())

		last := h.r.nodeKey("K2")

		node, err := h.register(pak, last, machine)
		require.NoError(t, err)
		require.Equal(t, []string{"register K1", "rotate K1 K2"}, h.r.calls())
		h.requireAgree(t, node, pak, last)
		assert.Zero(t, h.remembered())
	})

	t.Run("a rotation", func(t *testing.T) {
		h := newRemembering(t)
		pak, machine, first := h.preAuthKey(t), key.NewMachine().Public(), h.r.nodeKey("K1")

		node, err := h.register(pak, first, machine)
		require.NoError(t, err)
		h.r.calls()

		mend := failCommits(t, h.s, "UPDATE")

		_, err = h.register(pak, h.r.nodeKey("K2"), machine)
		require.ErrorContains(t, err, "FOREIGN KEY")
		mend()

		assertNodeKey(t, h.s, node.ID(), first)
		require.Equal(t, []string{"rotate K1 K2"}, h.r.calls())
		require.Equal(t, 1, h.remembered())

		last := h.r.nodeKey("K3")

		_, err = h.register(pak, last, machine)
		require.NoError(t, err)
		require.Equal(t, []string{"rotate K1 K2", "rotate K2 K3"}, h.r.calls())
		h.requireAgree(t, node, pak, last)
		assert.Zero(t, h.remembered())
	})
}

// TestUnansweredWhenNoIDIsReserved: the head cannot reserve an id for the next
// attempt. Nothing is sent, and the registration is still remembered.
func TestUnansweredWhenNoIDIsReserved(t *testing.T) {
	h := newRemembering(t)
	pak, machine := h.preAuthKey(t), key.NewMachine().Public()

	h.r.next(droppedAfter)

	_, err := h.register(pak, h.r.nodeKey("K1"), machine)
	require.Error(t, err)
	h.r.calls()

	reserve := refuseReservations(t, h.s)

	_, err = h.register(pak, h.r.nodeKey("K2"), machine)
	require.ErrorIs(t, err, errNotReserved)
	require.Empty(t, h.r.calls())
	require.Equal(t, 1, h.remembered())

	reserve()

	last := h.r.nodeKey("K3")

	node, err := h.register(pak, last, machine)
	require.NoError(t, err)
	require.Equal(t, []string{"register K1", "rotate K1 K3"}, h.r.calls())
	h.requireAgree(t, node, pak, last)
}

// TestUnansweredManyMachinesAtOnce: every one of them is remembered, and each
// gets its own node.
func TestUnansweredManyMachinesAtOnce(t *testing.T) {
	const machines = 12

	h := newRemembering(t)
	paks := make([]*types.PreAuthKeyNew, machines)
	keys := make([]key.MachinePublic, machines)

	all := func(register func(i int)) {
		var wg sync.WaitGroup

		for i := range machines {
			wg.Go(func() { register(i) })
		}

		wg.Wait()
	}

	faults := make([]fault, machines)

	for i := range machines {
		paks[i], keys[i] = h.preAuthKey(t), key.NewMachine().Public()
		faults[i] = failedBefore
	}

	h.r.next(faults...)
	all(func(i int) {
		_, err := h.register(paks[i], h.r.nodeKey("first"), keys[i])
		assert.Error(t, err)
	})
	require.Equal(t, machines, h.remembered())

	nodes := make([]types.NodeView, machines)
	second := make([]key.NodePublic, machines)

	all(func(i int) {
		var err error

		second[i] = h.r.nodeKey("second")
		nodes[i], err = h.register(paks[i], second[i], keys[i])
		assert.NoError(t, err)
	})

	for i := range machines {
		h.requireAgree(t, nodes[i], paks[i], second[i])
	}

	assert.Zero(t, h.remembered())
}

// TestUnansweredIsForgottenWhenTheHeadStarts: it is in memory. A device whose
// call was lost before the head stopped is refused after it has started, as
// every such device was before the head remembered.
func TestUnansweredIsForgottenWhenTheHeadStarts(t *testing.T) {
	h := newRemembering(t)
	pak, machine := h.preAuthKey(t), key.NewMachine().Public()

	h.r.next(droppedAfter)

	_, err := h.register(pak, h.r.nodeKey("K1"), machine)
	require.Error(t, err)
	require.NoError(t, h.s.Close())

	h.start(t)
	h.r.calls()

	_, err = h.register(pak, h.r.nodeKey("K2"), machine)
	requirePAKError(t, err, "authkey is bound to a different machine")
	require.Equal(t, []string{"register K2"}, h.r.calls())
}

// TestUnansweredIsForgottenWithItsNode: a node that is deleted takes with it
// what is remembered of it.
func TestUnansweredIsForgottenWithItsNode(t *testing.T) {
	h := newRemembering(t)
	pak, machine := h.preAuthKey(t), key.NewMachine().Public()

	node, err := h.register(pak, h.r.nodeKey("K1"), machine)
	require.NoError(t, err)

	h.r.next(droppedAfter)

	_, err = h.register(pak, h.r.nodeKey("K2"), machine)
	require.Error(t, err)
	require.Equal(t, 1, h.remembered())

	_, err = h.s.DeleteNode(node)
	require.NoError(t, err)
	assert.Zero(t, h.remembered())
}

// TestUnansweredKeyExpired: a request with an expired key is refused before
// anything remembered is looked at, and the registry is asked nothing.
func TestUnansweredKeyExpired(t *testing.T) {
	h := newRemembering(t)
	pak, machine := h.preAuthKey(t), key.NewMachine().Public()

	h.r.next(droppedAfter)

	_, err := h.register(pak, h.r.nodeKey("K1"), machine)
	require.Error(t, err)
	h.r.calls()

	require.NoError(t, h.s.ExpirePreAuthKey(pak.ID))

	_, err = h.register(pak, h.r.nodeKey("K2"), machine)
	requirePAKError(t, err, "authkey expired")
	require.Empty(t, h.r.calls())
}

// TestWhatIsRememberedOfAnAnswer: every answer a registration can get, and
// whether the head remembers the call.
func TestWhatIsRememberedOfAnAnswer(t *testing.T) {
	answers := map[int]bool{
		http.StatusUnauthorized:        false,
		http.StatusForbidden:           false,
		http.StatusNotFound:            false,
		http.StatusConflict:            false,
		http.StatusGone:                false,
		http.StatusUnprocessableEntity: false,
		http.StatusTooManyRequests:     false,
		http.StatusBadRequest:          true,
		http.StatusInternalServerError: true,
		http.StatusBadGateway:          true,
		http.StatusServiceUnavailable:  true,
		http.StatusGatewayTimeout:      true,
	}

	remembered := func(t *testing.T, hook RegistryHook) int {
		t.Helper()

		h := newRemembering(t)
		h.s.SetRegistryHook(hook)

		_, err := h.register(h.preAuthKey(t), h.r.nodeKey("K1"), key.NewMachine().Public())
		require.Error(t, err)

		return h.remembered()
	}

	for status, want := range answers {
		t.Run(strconv.Itoa(status), func(t *testing.T) {
			fake := newFakeRegistry(t)
			fake.answers(status, `{"error":"x"}`)

			got := remembered(t, NewRegistryHook(registry.New(fake.server.URL, "test-bearer"), nil))
			assert.Equal(t, want, got == 1)
		})
	}

	t.Run("409, not a computer's key", func(t *testing.T) {
		fake := newFakeRegistry(t)
		fake.answers(http.StatusConflict, `{"error":"not_a_computer"}`)
		assert.Zero(t, remembered(t, NewRegistryHook(registry.New(fake.server.URL, "test-bearer"), nil)))
	})

	// The registry has no 403 and no 410 for a rotation, so there they are
	// statuses the head has no meaning for.
	rotationAnswers := maps.Clone(answers)
	rotationAnswers[http.StatusForbidden] = true
	rotationAnswers[http.StatusGone] = true

	for status, want := range rotationAnswers {
		t.Run("a rotation, "+strconv.Itoa(status), func(t *testing.T) {
			h := newRemembering(t)
			pak, machine := h.preAuthKey(t), key.NewMachine().Public()

			_, err := h.register(pak, h.r.nodeKey("K1"), machine)
			require.NoError(t, err)

			fake := newFakeRegistry(t)
			fake.refusesRotation(status)
			h.s.SetRegistryHook(NewRegistryHook(registry.New(fake.server.URL, "test-bearer"), nil))

			_, err = h.register(pak, h.r.nodeKey("K2"), machine)
			require.Error(t, err)
			assert.Equal(t, want, h.remembered() == 1)
		})
	}

	t.Run("not reached", func(t *testing.T) {
		away := registry.New("http://127.0.0.1:1", "test-bearer")
		assert.Equal(t, 1, remembered(t, NewRegistryHook(away, nil)))
	})

	t.Run("not sent", func(t *testing.T) {
		spent := func(context.Context) error { return registry.ErrBusy }
		busy := registry.New("http://127.0.0.1:1", "test-bearer", registry.WithAdmission(spent))
		assert.Zero(t, remembered(t, NewRegistryHook(busy, nil)))
	})
}

// deadlines is a registry that notes the deadline each call is made under.
type deadlines struct {
	of    []time.Time
	world *registry.World
	seeds int
}

func (d *deadlines) Registered(ctx context.Context, _ registry.Registration) (*registry.World, error) {
	d.note(ctx)

	return d.world, nil
}

func (d *deadlines) Rotated(ctx context.Context, _ registry.Rotation) error {
	d.note(ctx)

	return nil
}

func (d *deadlines) SeedWorld(_ types.NodeID, world *registry.World) {
	if world != nil {
		d.seeds++
	}
}

func (d *deadlines) note(ctx context.Context) {
	at, _ := ctx.Deadline()
	d.of = append(d.of, at)
}

// TestCallsOfOneWriteShareADeadline: a write that sends a call again holds its
// transaction no longer than one that makes a single call. And the World that
// answers a registration of a node key the device no longer has is not kept.
func TestCallsOfOneWriteShareADeadline(t *testing.T) {
	h := newRemembering(t)
	pak, machine := h.preAuthKey(t), key.NewMachine().Public()

	h.r.next(droppedAfter)

	_, err := h.register(pak, h.r.nodeKey("K1"), machine)
	require.Error(t, err)

	d := &deadlines{world: &registry.World{Revision: 7}}
	h.s.SetRegistryHook(d)

	began := time.Now()

	_, err = h.register(pak, h.r.nodeKey("K2"), machine)
	require.NoError(t, err)
	require.Len(t, d.of, 2)
	assert.Equal(t, d.of[0], d.of[1])
	assert.WithinDuration(t, began.Add(10*time.Second), d.of[0], 5*time.Second)
	assert.Zero(t, d.seeds)

	// One that has the node key the device has is.
	_, err = h.register(h.preAuthKey(t), h.r.nodeKey("L1"), key.NewMachine().Public())
	require.NoError(t, err)
	assert.Equal(t, 1, d.seeds)
}

// TestUnansweredCallsAreBounded is the memory's own rules.
func TestUnansweredCallsAreBounded(t *testing.T) {
	require.Equal(t, 4096, maxUnansweredCalls, "docs/registry-mode.md says how many")
	require.Equal(t, time.Hour, maxUnansweredCallAge, "docs/registry-mode.md says how long")

	now := time.Now()
	machine := key.NewMachine().Public()
	nodeKey := key.NewNode().Public()
	move := nodeKeyMove{from: nodeKey, to: key.NewNode().Public()}

	expiring := func(id uint64, in time.Duration) *types.PreAuthKey {
		return &types.PreAuthKey{ID: id, Expiration: new(now.Add(in))}
	}
	entry := unansweredRegistration{machine: machine, nodeKey: nodeKey}

	t.Run("in all", func(t *testing.T) {
		var calls unansweredCalls

		// One that goes in a minute, and the rest in ten: half of them
		// registrations and half rotations.
		calls.rememberRegistration(expiring(0, time.Minute), entry, now)

		for i := 1; i < maxUnansweredCalls; i++ {
			pak := expiring(uint64(i), 10*time.Minute) //nolint:gosec // small
			if i%2 == 0 {
				calls.rememberRegistration(pak, entry, now)
			} else {
				calls.rememberRotation(types.NodeID(i), move, now) //nolint:gosec // small
			}
		}

		count := func() int { return len(calls.registrations) + len(calls.rotations) }
		require.Equal(t, maxUnansweredCalls, count())

		// Full: a new one of either kind is not kept, and nothing goes.
		late := expiring(1_000_000, 10*time.Minute)
		calls.rememberRegistration(late, entry, now)
		calls.rememberRotation(1_000_000, move, now)
		require.Equal(t, maxUnansweredCalls, count())

		_, ok := calls.registration(late, machine, now)
		require.False(t, ok)
		require.True(t, calls.rotation(1_000_000, now).isZero())

		// One that is there is still brought up to date.
		moved := entry
		moved.moved = move
		calls.rememberRegistration(expiring(2, 10*time.Minute), moved, now)

		held, ok := calls.registration(expiring(2, 0), machine, now)
		require.True(t, ok)
		require.Equal(t, move, held.moved)

		later := nodeKeyMove{from: move.to, to: key.NewNode().Public()}
		calls.rememberRotation(1, later, now)
		require.Equal(t, later, calls.rotation(1, now))
		require.Equal(t, maxUnansweredCalls, count())

		// And there is room when one has gone out of date.
		calls.rememberRegistration(late, entry, now.Add(time.Minute))

		_, ok = calls.registration(late, machine, now.Add(time.Minute))
		require.True(t, ok)
		require.Equal(t, maxUnansweredCalls, count())
	})

	t.Run("in time", func(t *testing.T) {
		tests := []struct {
			name  string
			pak   *types.PreAuthKey
			lasts time.Duration
		}{
			{"until the key expires", expiring(1, 10*time.Minute), 10 * time.Minute},
			{"an hour, for a key that lasts longer", expiring(1, 24*time.Hour), time.Hour},
			{"an hour, for a key that never expires", &types.PreAuthKey{ID: 1}, time.Hour},
		}

		for _, tt := range tests {
			t.Run(tt.name, func(t *testing.T) {
				var calls unansweredCalls

				calls.rememberRegistration(tt.pak, entry, now)

				before, after := now.Add(tt.lasts-time.Second), now.Add(tt.lasts)

				_, ok := calls.registration(tt.pak, machine, before)
				require.True(t, ok)

				_, ok = calls.registration(tt.pak, machine, after)
				require.False(t, ok)
			})
		}
	})

	t.Run("a rotation, for an hour after it was last sent", func(t *testing.T) {
		var calls unansweredCalls

		calls.rememberRotation(1, move, now)
		require.Equal(t, move, calls.rotation(1, now.Add(time.Hour-time.Second)))
		require.True(t, calls.rotation(1, now.Add(time.Hour)).isZero())

		calls.rememberRotation(1, move, now.Add(time.Minute))
		require.Equal(t, move, calls.rotation(1, now.Add(time.Hour)))
	})

	t.Run("what is out of date goes when a rotation is remembered", func(t *testing.T) {
		var calls unansweredCalls

		calls.rememberRegistration(expiring(1, time.Minute), entry, now)
		calls.rememberRotation(1, move, now.Add(-time.Hour))
		calls.rememberRotation(2, move, now)
		require.Len(t, calls.registrations, 1)
		require.Len(t, calls.rotations, 1, "the first went as the second came")

		calls.rememberRotation(3, move, now.Add(time.Minute))
		require.Empty(t, calls.registrations)
		require.Len(t, calls.rotations, 2)
	})

	t.Run("one for a key, and the first machine's", func(t *testing.T) {
		var calls unansweredCalls

		pak := expiring(1, 10*time.Minute)
		another := unansweredRegistration{
			machine: key.NewMachine().Public(),
			nodeKey: key.NewNode().Public(),
		}

		calls.rememberRegistration(pak, entry, now)
		calls.rememberRegistration(pak, another, now)

		held, ok := calls.registration(pak, machine, now)
		require.True(t, ok)
		require.Equal(t, nodeKey, held.nodeKey)

		_, ok = calls.registration(pak, another.machine, now)
		require.False(t, ok)
		require.Len(t, calls.registrations, 1)
	})
}
