package state

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/juanfont/headscale/hscontrol/registry"
	"github.com/juanfont/headscale/hscontrol/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
	"tailscale.com/types/key"
)

// # An id the head has sent to the registry is not given to another machine
//
// The registry keeps one node under one head node id. These tests check the
// ids it is sent, by what becomes of the write that sent them.

// idOutcome is what becomes of one registration at an [idRegistry].
type idOutcome int

const (
	idAnswered idOutcome = iota
	// idUnreadable: recorded, and the answer is 200 with half a body.
	idUnreadable
	// idDropped: recorded, and the connection closes without an answer.
	idDropped
	// idFailed: recorded, and answered 500.
	idFailed
	// idNotRecorded: answered 503, with nothing recorded.
	idNotRecorded
	// idRefused: answered 409, with nothing recorded.
	idRefused
)

// idRegistry is a registry that holds each head node id for the pre-auth key
// it was registered with, and refuses it with 409 to any other.
type idRegistry struct {
	server *httptest.Server

	mu       sync.Mutex
	held     map[string]string // the pre-auth key, by head node id
	outcomes []idOutcome
	sent     []string
}

func newIDRegistry(t *testing.T) *idRegistry {
	t.Helper()

	r := &idRegistry{held: map[string]string{}}
	r.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if !assert.Equal(t, "/overlay/head/register", req.URL.Path) {
			return
		}

		var reg registry.Registration
		if !assert.NoError(t, json.NewDecoder(req.Body).Decode(&reg)) {
			return
		}

		r.mu.Lock()
		defer r.mu.Unlock()

		r.sent = append(r.sent, reg.HeadNodeID)

		outcome := idAnswered
		if len(r.outcomes) > 0 {
			outcome, r.outcomes = r.outcomes[0], r.outcomes[1:]
		}

		holder, taken := r.held[reg.HeadNodeID]

		switch {
		case outcome == idNotRecorded:
			w.WriteHeader(http.StatusServiceUnavailable)

			return
		case outcome == idRefused, taken && holder != reg.PreauthKeyID:
			w.WriteHeader(http.StatusConflict)

			return
		}

		// A key registered again moves to the id it comes with.
		for id, holder := range r.held {
			if holder == reg.PreauthKeyID {
				delete(r.held, id)
			}
		}

		r.held[reg.HeadNodeID] = reg.PreauthKeyID

		switch outcome {
		case idDropped:
			panic(http.ErrAbortHandler)
		case idFailed:
			w.WriteHeader(http.StatusInternalServerError)
		case idUnreadable:
			_, _ = w.Write([]byte(`{"node_id":`))
		case idAnswered, idNotRecorded, idRefused:
			_, _ = w.Write([]byte(`{"node_id":"n","world":null}`))
		}
	}))
	t.Cleanup(r.server.Close)

	return r
}

func (r *idRegistry) next(outcomes ...idOutcome) {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.outcomes = outcomes
}

// hold has the registry keep a node under id that the head does not have.
func (r *idRegistry) hold(id types.NodeID) {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.held[registry.NodeID(id.Uint64())] = "a key of another node"
}

// ids is every id sent, in order.
func (r *idRegistry) ids() []string {
	r.mu.Lock()
	defer r.mu.Unlock()

	return append([]string(nil), r.sent...)
}

// sendingHead is a head on a database that can be started again.
type sendingHead struct {
	s    *State
	r    *idRegistry
	path string
	user *types.User
}

func newSendingHead(t *testing.T) *sendingHead {
	t.Helper()

	h := &sendingHead{r: newIDRegistry(t), path: t.TempDir() + "/headscale.db"}
	h.start(t)
	h.user = h.s.CreateUserForTest("sending-user")

	return h
}

func (h *sendingHead) start(t *testing.T) {
	t.Helper()

	s, err := NewState(persistTestConfig(h.path))
	require.NoError(t, err)
	t.Cleanup(func() { _ = s.Close() })

	s.SetRegistryHook(NewRegistryHook(registry.New(h.r.server.URL, "test-bearer"), nil))
	h.s = s
}

func (h *sendingHead) restart(t *testing.T) {
	t.Helper()

	require.NoError(t, h.s.Close())
	h.start(t)
}

// device is a machine with a single-use key of its own.
type device struct {
	pak     *types.PreAuthKeyNew
	machine key.MachinePublic
	nodeKey key.NodePublic
}

func (h *sendingHead) device(t *testing.T) device {
	t.Helper()

	pak, err := h.s.CreatePreAuthKey(h.user.TypedID(), false, false, nil, nil)
	require.NoError(t, err)

	return device{pak, key.NewMachine().Public(), key.NewNode().Public()}
}

func (h *sendingHead) register(d device) (types.NodeView, error) {
	node, _, err := h.s.HandleNodeFromPreAuthKey(registerRequest(d.pak, d.nodeKey), d.machine)

	return node, err
}

// requireSent checks that node has the id that was sent last, that no id was
// sent twice, and that calls registrations were sent in all.
func (h *sendingHead) requireSent(t *testing.T, node types.NodeView, calls int) {
	t.Helper()

	ids := h.r.ids()
	require.Len(t, ids, calls, "one call for each registration")
	require.Equal(t, registry.NodeID(node.ID().Uint64()), ids[len(ids)-1])

	seen := map[string]bool{}
	for _, id := range ids {
		require.False(t, seen[id], "id %s was sent twice", id)
		seen[id] = true
	}

	row, err := h.s.DB().GetNodeByID(node.ID())
	require.NoError(t, err)
	require.Equal(t, node.NodeKey(), row.NodeKey)
}

// TestSentIDIsNotGivenAgain: the write that sent an id is undone. The next
// machine has another id and is registered at its first attempt, on the head as
// it is and on one that has started again, and so is the first machine after
// it.
func TestSentIDIsNotGivenAgain(t *testing.T) {
	outcomes := map[string]idOutcome{
		"the registry said yes":          idUnreadable,
		"recorded, and no answer":        idDropped,
		"recorded, and answered 500":     idFailed,
		"not recorded, and answered 503": idNotRecorded,
		"the registry refused":           idRefused,
	}

	for name, outcome := range outcomes {
		for _, restart := range []bool{false, true} {
			if restart {
				name += ", and the head started again"
			}

			t.Run(name, func(t *testing.T) {
				h := newSendingHead(t)
				first, second := h.device(t), h.device(t)

				h.r.next(outcome)

				_, err := h.register(first)
				require.Error(t, err)
				assertNoNodes(t, h.s)

				if restart {
					h.restart(t)
				}

				node, err := h.register(second)
				require.NoError(t, err)
				h.requireSent(t, node, 2)

				again, err := h.register(first)
				require.NoError(t, err)
				h.requireSent(t, again, 3)
			})
		}
	}
}

// TestSentIDTakenAtTheRegistry: the head starts from a database whose next id
// is one the registry has another node under. One registration is refused, and
// the next has a new id, whichever machine it is from. The database is left
// as an undone insert leaves it: with no count at all where it never held a
// node, and with the last node's id where it did.
func TestSentIDTakenAtTheRegistry(t *testing.T) {
	tests := []struct {
		name  string
		nodes int
		same  bool
	}{
		{"a head with no nodes, another machine next", 0, false},
		{"a head with no nodes, the same machine next", 0, true},
		{"a head with nodes, another machine next", 3, false},
		{"a head with nodes, the same machine next", 3, true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			h := newSendingHead(t)

			var last types.NodeID

			for range tt.nodes {
				node, err := h.register(h.device(t))
				require.NoError(t, err)

				last = node.ID()
			}

			h.r.hold(last + 1)
			h.restart(t)

			refused := h.device(t)

			_, err := h.register(refused)
			require.Error(t, err)

			require.ErrorIs(t, err, registry.ErrRefused)

			ids := h.r.ids()
			require.Equal(t, registry.NodeID((last + 1).Uint64()), ids[len(ids)-1])

			next := refused
			if !tt.same {
				next = h.device(t)
			}

			node, err := h.register(next)
			require.NoError(t, err)
			require.Equal(t, last+2, node.ID())
			h.requireSent(t, node, tt.nodes+2)
		})
	}
}

// TestSentIDsOfMachinesAtOnce: machines that register together have an id
// each, those whose write is undone as well.
func TestSentIDsOfMachinesAtOnce(t *testing.T) {
	for _, machines := range []int{2, 16} {
		t.Run(strconv.Itoa(machines), func(t *testing.T) {
			h := newSendingHead(t)
			devices := make([]device, machines)

			for i := range devices {
				devices[i] = h.device(t)
			}

			// Every other one is undone, after the registry recorded it.
			outcomes := make([]idOutcome, machines)
			for i := range outcomes {
				if i%2 == 0 {
					outcomes[i] = idDropped
				}
			}

			h.r.next(outcomes...)

			errs := make([]error, machines)

			var wg sync.WaitGroup

			for i := range devices {
				wg.Go(func() { _, errs[i] = h.register(devices[i]) })
			}

			wg.Wait()

			undone := 0

			for i, err := range errs {
				if err == nil {
					continue
				}

				undone++

				_, err := h.register(devices[i])
				require.NoError(t, err)
			}

			require.Equal(t, machines/2, undone)
			require.Equal(t, machines, h.s.ListNodes().Len())

			ids := h.r.ids()
			require.Len(t, ids, machines+undone)

			seen := map[string]bool{}
			for _, id := range ids {
				require.False(t, seen[id], "id %s was sent twice", id)
				seen[id] = true
			}
		})
	}
}

// TestSentIDOfADeletedNode: the id of a node that was registered and deleted
// stays taken, the highest one included.
func TestSentIDOfADeletedNode(t *testing.T) {
	h := newSendingHead(t)

	node, err := h.register(h.device(t))
	require.NoError(t, err)

	_, err = h.s.DeleteNode(node)
	require.NoError(t, err)

	next, err := h.register(h.device(t))
	require.NoError(t, err)
	h.requireSent(t, next, 2)
}

// TestOneAttemptTakesOneID: an attempt that is refused takes one id, and one
// that is refused before the registry is asked takes none.
func TestOneAttemptTakesOneID(t *testing.T) {
	const attempts = 5

	h := newSendingHead(t)
	d := h.device(t)

	outcomes := make([]idOutcome, attempts)
	for i := range outcomes {
		outcomes[i] = idRefused
	}

	h.r.next(outcomes...)

	for range attempts {
		_, err := h.register(d)
		require.Error(t, err)
	}

	expired := h.device(t)
	require.NoError(t, h.s.ExpirePreAuthKey(expired.pak.ID))

	_, err := h.register(expired)
	require.Error(t, err)

	node, err := h.register(d)
	require.NoError(t, err)
	require.Equal(t, types.NodeID(attempts+1), node.ID())
	h.requireSent(t, node, attempts+1)

	// Nor does a node that registers again.
	_, err = h.register(d)
	require.NoError(t, err)

	other, err := h.register(h.device(t))
	require.NoError(t, err)
	require.Equal(t, node.ID()+1, other.ID())
}

// TestNoRegistryReservesNoID: a head with no registry sends no id, and leaves
// them to the database: a write that is undone takes none.
func TestNoRegistryReservesNoID(t *testing.T) {
	s, pak, _ := registryTestState(t, nil)

	register := func() (types.NodeView, error) {
		node, _, err := s.HandleNodeFromPreAuthKey(
			registerRequest(pak, key.NewNode().Public()), key.NewMachine().Public(),
		)

		return node, err
	}

	require.NoError(t, s.db.DB.Exec(`CREATE TRIGGER undo AFTER INSERT ON nodes
		BEGIN SELECT RAISE(ABORT, 'undone'); END`).Error)

	_, err := register()
	require.ErrorContains(t, err, "undone")
	require.NoError(t, s.db.DB.Exec(`DROP TRIGGER undo`).Error)

	node, err := register()
	require.NoError(t, err)
	require.Equal(t, types.NodeID(1), node.ID())
}

// failCommits makes every commit fail that follows a write of a node of the
// kind that when names, "INSERT" or "UPDATE", until the function it answers is
// called. The write itself succeeds: a row beside it breaks a foreign key that
// is not looked at before the commit.
func failCommits(t *testing.T, s *State, when string) func() {
	t.Helper()

	exec := func(statement string) {
		t.Helper()
		require.NoError(t, s.db.DB.Exec(statement).Error)
	}

	exec(`CREATE TABLE commit_parent (id integer PRIMARY KEY)`)
	exec(`CREATE TABLE commit_child (parent integer
		REFERENCES commit_parent (id) DEFERRABLE INITIALLY DEFERRED)`)
	exec(`CREATE TRIGGER fail_commit AFTER ` + when + ` ON nodes
		BEGIN INSERT INTO commit_child VALUES (1); END`)

	return func() {
		t.Helper()

		// SQLite leaves a transaction open whose commit failed.
		exec(`ROLLBACK`)
		exec(`DROP TRIGGER fail_commit`)
		exec(`DROP TABLE commit_child`)
		exec(`DROP TABLE commit_parent`)
	}
}

// TestSentIDWhenTheCommitFails: the registry recorded the registration and
// said so, and the head's commit then fails. The id stays taken.
func TestSentIDWhenTheCommitFails(t *testing.T) {
	h := newSendingHead(t)
	first, second := h.device(t), h.device(t)

	mend := failCommits(t, h.s, "INSERT")

	_, err := h.register(first)
	require.ErrorContains(t, err, "FOREIGN KEY")
	require.Len(t, h.r.ids(), 1, "the registry was asked, and said yes")

	mend()
	assertNoNodes(t, h.s)

	node, err := h.register(second)
	require.NoError(t, err)
	h.requireSent(t, node, 2)

	again, err := h.register(first)
	require.NoError(t, err)
	h.requireSent(t, again, 3)
}

var errNotReserved = errors.New("not reserved")

// refuseReservations makes the head unable to reserve a node id, until the
// function it answers is called.
func refuseReservations(t *testing.T, s *State) func() {
	t.Helper()

	refuse := true

	err := s.db.DB.Callback().Row().Before("gorm:row").
		Register("test:not_reserved", func(tx *gorm.DB) {
			if refuse && strings.Contains(tx.Statement.SQL.String(), "sqlite_sequence") {
				_ = tx.AddError(errNotReserved)
			}
		})
	require.NoError(t, err)

	return func() { refuse = false }
}

// TestNoIDIsSentThatIsNotReserved: where the head cannot reserve an id, the
// registration fails with nothing sent and nothing written.
func TestNoIDIsSentThatIsNotReserved(t *testing.T) {
	h := newSendingHead(t)
	d := h.device(t)

	reserve := refuseReservations(t, h.s)

	_, err := h.register(d)
	require.ErrorIs(t, err, errNotReserved)
	require.Empty(t, h.r.ids())
	assertNoNodes(t, h.s)

	reserve()

	node, err := h.register(d)
	require.NoError(t, err)
	h.requireSent(t, node, 1)
}
