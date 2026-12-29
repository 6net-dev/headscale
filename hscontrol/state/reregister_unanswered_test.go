package state

import (
	"context"
	"errors"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/juanfont/headscale/hscontrol/registry"
	"github.com/juanfont/headscale/hscontrol/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
	"tailscale.com/tailcfg"
	"tailscale.com/types/key"
)

// # A registration the head kept and the device never heard of
//
// The head commits a registration and then answers it. An answer that does
// not arrive leaves the two apart: the head holds a node and has spent the
// key, and the device holds nothing it can use. The client makes a new node
// key for every login it tries until one is answered, so what comes back is
// the same machine with the same key under a node key the head has not seen.

// TestPAKReregisterUnanswered is the rule itself, a case at a time.
func TestPAKReregisterUnanswered(t *testing.T) {
	now := time.Now()
	past := now.Add(-time.Hour)
	future := now.Add(time.Hour)
	zero := time.Time{}

	held := key.NewNode().Public()
	asked := key.NewNode().Public()

	const (
		keyID      = uint64(7)
		otherKeyID = uint64(8)
		userID     = uint(3)
		otherUser  = uint(4)
	)

	usersKey := func(change func(*types.PreAuthKey)) *types.PreAuthKey {
		pak := &types.PreAuthKey{ID: keyID, UserID: new(userID), Used: true}
		if change != nil {
			change(pak)
		}

		return pak
	}

	taggedKey := func() *types.PreAuthKey {
		return &types.PreAuthKey{ID: keyID, Tags: []string{"tag:a"}, Used: true}
	}

	usersNode := func(change func(*types.Node)) types.NodeView {
		node := &types.Node{
			ID:        1,
			NodeKey:   held,
			UserID:    new(userID),
			AuthKeyID: new(keyID),
		}
		if change != nil {
			change(node)
		}

		return node.View()
	}

	taggedNode := func() types.NodeView {
		return (&types.Node{
			ID:        1,
			NodeKey:   held,
			Tags:      []string{"tag:a"},
			AuthKeyID: new(keyID),
		}).View()
	}

	tests := []struct {
		name    string
		node    types.NodeView
		pak     *types.PreAuthKey
		nodeKey key.NodePublic
		want    bool
	}{
		{"unanswered, a user's key", usersNode(nil), usersKey(nil), asked, true},
		{"unanswered, a tagged key", taggedNode(), taggedKey(), asked, true},
		{
			"unanswered, node expiry ahead",
			usersNode(func(n *types.Node) { n.Expiry = &future }),
			usersKey(nil), asked, true,
		},
		{
			"unanswered, zero node expiry",
			usersNode(func(n *types.Node) { n.Expiry = &zero }),
			usersKey(nil), asked, true,
		},
		{
			"unanswered, key expiry ahead",
			usersNode(nil),
			usersKey(func(k *types.PreAuthKey) { k.Expiration = &future }),
			asked, true,
		},
		{"no node", types.NodeView{}, usersKey(nil), asked, false},
		{"no key", usersNode(nil), nil, asked, false},
		{"its own node key", usersNode(nil), usersKey(nil), held, false},
		{
			"key expired",
			usersNode(nil),
			usersKey(func(k *types.PreAuthKey) { k.Expiration = &past }),
			asked, false,
		},
		{
			"another key made the node",
			usersNode(func(n *types.Node) { n.AuthKeyID = new(otherKeyID) }),
			usersKey(nil), asked, false,
		},
		{
			"no key made the node",
			usersNode(func(n *types.Node) { n.AuthKeyID = nil }),
			usersKey(nil), asked, false,
		},
		{"a tagged key, a user's node", usersNode(nil), taggedKey(), asked, false},
		{"a user's key, a tagged node", taggedNode(), usersKey(nil), asked, false},
		{
			"another user's node",
			usersNode(func(n *types.Node) { n.UserID = new(otherUser) }),
			usersKey(nil), asked, false,
		},
		{
			"a key with no user, a user's node",
			usersNode(nil),
			usersKey(func(k *types.PreAuthKey) { k.UserID = nil }),
			asked, false,
		},
		{
			"node expired",
			usersNode(func(n *types.Node) { n.Expiry = &past }),
			usersKey(nil), asked, false,
		},
		{
			"a map request was stored",
			usersNode(func(n *types.Node) { n.DiscoKey = key.NewDisco().Public() }),
			usersKey(nil), asked, false,
		},
		{
			"a session was opened",
			usersNode(func(n *types.Node) { n.SessionEpoch = 1 }),
			usersKey(nil), asked, false,
		},
		{
			"a session is open",
			usersNode(func(n *types.Node) { n.ActiveSessions = 1 }),
			usersKey(nil), asked, false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			require.Equal(t, tt.want, pakReregisterUnanswered(tt.node, tt.pak, tt.nodeKey, now))
		})
	}
}

// unansweredState is a head on dbPath that records with fake. Called again on
// the same path it is that head started again.
func unansweredState(t *testing.T, dbPath string, fake *fakeRegistry) *State {
	t.Helper()

	s, err := NewState(persistTestConfig(dbPath))
	require.NoError(t, err)
	t.Cleanup(func() { _ = s.Close() })

	s.SetRegistryHook(NewRegistryHook(registry.New(fake.server.URL, "test-bearer"), nil))

	return s
}

// unanswered is a machine whose registration the head kept: a node under
// firstKey, made with a single-use key, and nothing heard from it since.
type unanswered struct {
	s        *State
	fake     *fakeRegistry
	dbPath   string
	pak      *types.PreAuthKeyNew
	machine  key.MachinePublic
	firstKey key.NodePublic
	node     types.NodeView
	req      tailcfg.RegisterRequest
}

func registerUnanswered(t *testing.T) *unanswered {
	t.Helper()

	u := &unanswered{
		fake:     newFakeRegistry(t),
		dbPath:   t.TempDir() + "/headscale.db",
		machine:  key.NewMachine().Public(),
		firstKey: key.NewNode().Public(),
	}
	u.s = unansweredState(t, u.dbPath, u.fake)
	u.registerWith(t, u.s.CreateUserForTest("unanswered-user"))

	return u
}

// registerWith mints a single-use key for user and registers the machine with
// it under firstKey.
func (u *unanswered) registerWith(t *testing.T, user *types.User) {
	t.Helper()

	pak, err := u.s.CreatePreAuthKey(user.TypedID(), false, false, nil, nil)
	require.NoError(t, err)

	u.pak = pak
	u.req = registerRequest(pak, u.firstKey)

	node, _, err := u.s.HandleNodeFromPreAuthKey(u.req, u.machine)
	require.NoError(t, err)

	u.node = node
}

// again is the device asking again under nodeKey: the same machine, the same
// key, and everything else it sent the first time.
func (u *unanswered) again(
	nodeKey key.NodePublic,
	opts ...RegisterOption,
) (types.NodeView, error) {
	req := u.req
	req.NodeKey = nodeKey

	node, _, err := u.s.HandleNodeFromPreAuthKey(req, u.machine, opts...)

	return node, err
}

// restart is the head started again on the same database.
func (u *unanswered) restart(t *testing.T) {
	t.Helper()

	require.NoError(t, u.s.Close())
	u.s = unansweredState(t, u.dbPath, u.fake)
}

func requireAlreadyUsed(t *testing.T, err error) {
	t.Helper()

	pakErr, ok := errors.AsType[types.PAKError](err)
	require.True(t, ok, "want a refusal of the key, got %v", err)
	require.Equal(t, "authkey already used", pakErr.Error())
}

// TestReregisterUnansweredTakesTheNewNodeKey: the device tries again under a
// new node key, and is given the node the head already holds for it.
func TestReregisterUnansweredTakesTheNewNodeKey(t *testing.T) {
	u := registerUnanswered(t)
	secondKey := key.NewNode().Public()

	// The answer is lost here. Nothing has been heard from the device
	// under the first node key, and nothing ever will be.
	second, err := u.again(secondKey)
	require.NoError(t, err, "the same machine, with the key its node was made with")

	assert.Equal(t, u.node.ID(), second.ID(), "it is the same node")
	assertNodeKey(t, u.s, u.node.ID(), secondKey)

	registrations, rotations := u.fake.recorded()
	assert.Len(t, registrations, 1, "there is one enrollment, and it was reported once")
	require.Len(t, rotations, 1)
	assert.Equal(t, registry.Rotation{
		HeadNodeID: registry.NodeID(u.node.ID().Uint64()),
		OldKey:     u.firstKey.String(),
		NewKey:     secondKey.String(),
	}, rotations[0])
}

// TestReregisterUnansweredKeepsTheIDAddressesOwnerAndTags: the node keeps its
// id, its addresses, its owner, its tags and its name, in the row and in the
// NodeStore, and the key stays spent. Its expiry is the request's, as it is
// when a node registers again under the node key it has: a tagged node has
// none.
func TestReregisterUnansweredKeepsTheIDAddressesOwnerAndTags(t *testing.T) {
	tests := []struct {
		name string
		tags []string
	}{
		{"a user's key", nil},
		{"a tagged key", []string{"tag:unanswered"}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := newRetagTestState(t)

			var userID *types.UserID
			if tt.tags == nil {
				userID = s.CreateUserForTest("unanswered-user").TypedID()
			}

			pak, err := s.CreatePreAuthKey(userID, false, false, nil, tt.tags)
			require.NoError(t, err)

			machine := key.NewMachine().Public()
			req := registerRequest(pak, key.NewNode().Public())

			first, _, err := s.HandleNodeFromPreAuthKey(req, machine)
			require.NoError(t, err)

			firstRow, err := s.DB().GetNodeByID(first.ID())
			require.NoError(t, err)

			req.NodeKey = key.NewNode().Public()
			req.Expiry = req.Expiry.Add(time.Hour)

			second, _, err := s.HandleNodeFromPreAuthKey(req, machine)
			require.NoError(t, err)

			secondRow, err := s.DB().GetNodeByID(first.ID())
			require.NoError(t, err)

			assert.Equal(t, req.NodeKey, second.NodeKey())
			assert.Equal(t, req.NodeKey, secondRow.NodeKey)

			assert.Equal(t, first.ID(), second.ID())
			assert.Equal(t, first.MachineKey(), second.MachineKey())
			assert.Equal(t, first.IPs(), second.IPs())
			assert.Equal(t, first.UserID(), second.UserID())
			assert.Equal(t, first.Tags().AsSlice(), second.Tags().AsSlice())
			assert.Equal(t, first.IsTagged(), second.IsTagged())
			assert.Equal(t, first.GivenName(), second.GivenName())
			assert.Equal(t, first.Hostname(), second.Hostname())
			assert.Equal(t, first.AuthKeyID(), second.AuthKeyID())
			assert.Equal(t, first.RegisterMethod(), second.RegisterMethod())

			assert.Equal(t, firstRow.IPv4, secondRow.IPv4)
			assert.Equal(t, firstRow.IPv6, secondRow.IPv6)
			assert.Equal(t, firstRow.UserID, secondRow.UserID)
			assert.Equal(t, firstRow.Tags, secondRow.Tags)
			assert.Equal(t, firstRow.GivenName, secondRow.GivenName)
			assert.Equal(t, firstRow.AuthKeyID, secondRow.AuthKeyID)

			if second.IsTagged() {
				assert.False(t, second.Expiry().Valid())
				assert.Nil(t, secondRow.Expiry)
			} else {
				require.NotNil(t, secondRow.Expiry)
				assert.WithinDuration(t, req.Expiry, second.Expiry().Get(), 0)
				assert.WithinDuration(t, req.Expiry, *secondRow.Expiry, 0)
			}

			assert.Equal(t, 1, s.ListNodes().Len(), "one machine, one node")

			spent, err := s.GetPreAuthKey(pak.Key)
			require.NoError(t, err)
			assert.True(t, spent.Used, "the key stays spent")
		})
	}
}

// TestReregisterUnansweredLeavesTheOldNodeKeyNoNode: nothing answers to the
// node key the device was never told it had.
func TestReregisterUnansweredLeavesTheOldNodeKeyNoNode(t *testing.T) {
	u := registerUnanswered(t)
	secondKey := key.NewNode().Public()

	_, err := u.again(secondKey)
	require.NoError(t, err)

	_, found := u.s.GetNodeByNodeKey(u.firstKey)
	assert.False(t, found, "the first node key names no node")

	node, found := u.s.GetNodeByNodeKey(secondKey)
	require.True(t, found)
	assert.Equal(t, u.node.ID(), node.ID())
}

// TestReregisterUnansweredTwiceAtOnce: two attempts that arrive together are
// taken one after the other, and leave one node under one node key.
func TestReregisterUnansweredTwiceAtOnce(t *testing.T) {
	u := registerUnanswered(t)

	keys := []key.NodePublic{key.NewNode().Public(), key.NewNode().Public()}
	errs := make([]error, len(keys))

	var wg sync.WaitGroup

	for i := range keys {
		wg.Go(func() {
			_, errs[i] = u.again(keys[i])
		})
	}

	wg.Wait()

	require.NoError(t, errs[0])
	require.NoError(t, errs[1])

	require.Equal(t, 1, u.s.ListNodes().Len())

	_, rotations := u.fake.recorded()
	require.Len(t, rotations, 2)
	assert.Equal(t, u.firstKey.String(), rotations[0].OldKey)
	assert.Equal(t, rotations[0].NewKey, rotations[1].OldKey, "the second follows the first")

	var last, other key.NodePublic
	if rotations[1].NewKey == keys[0].String() {
		last, other = keys[0], keys[1]
	} else {
		last, other = keys[1], keys[0]
	}

	assertNodeKey(t, u.s, u.node.ID(), last)

	_, found := u.s.GetNodeByNodeKey(other)
	assert.False(t, found, "the node key that was replaced names no node")
}

// TestReregisterUnansweredRefused is every way the same key is still refused
// under a new node key. Each leaves the node as it was and asks the registry
// nothing.
func TestReregisterUnansweredRefused(t *testing.T) {
	tests := []struct {
		name string
		// then is what happens between the registration and the second
		// attempt.
		then func(t *testing.T, u *unanswered)
		// refused checks the error. Nil means "authkey already used".
		refused func(t *testing.T, err error)
		// gone is set where the node is no longer there to compare.
		gone bool
	}{
		{
			name: "the node was removed",
			then: func(t *testing.T, u *unanswered) {
				t.Helper()

				_, err := u.s.DeleteNode(u.node)
				require.NoError(t, err)
			},
			gone: true,
		},
		{
			name: "the key has expired",
			then: func(t *testing.T, u *unanswered) {
				t.Helper()

				require.NoError(t, u.s.ExpirePreAuthKey(u.pak.ID))
			},
			refused: func(t *testing.T, err error) {
				t.Helper()

				pakErr, ok := errors.AsType[types.PAKError](err)
				require.True(t, ok, "want a refusal of the key, got %v", err)
				require.Equal(t, "authkey expired", pakErr.Error())
			},
		},
		{
			name: "the key was deleted",
			then: func(t *testing.T, u *unanswered) {
				t.Helper()

				require.NoError(t, u.s.DeletePreAuthKey(u.pak.ID))
			},
			refused: func(t *testing.T, err error) {
				t.Helper()

				require.ErrorIs(t, err, gorm.ErrRecordNotFound)
			},
		},
		{
			name: "the node has expired",
			then: func(t *testing.T, u *unanswered) {
				t.Helper()

				_, _, err := u.s.SetNodeExpiry(u.node.ID(), new(time.Now().Add(-time.Minute)))
				require.NoError(t, err)
			},
		},
		{
			name: "it has sent a map request",
			then: func(t *testing.T, u *unanswered) {
				t.Helper()

				sendMapRequest(t, u)
			},
		},
		{
			name: "it has sent a map request, and the head has started again",
			then: func(t *testing.T, u *unanswered) {
				t.Helper()

				sendMapRequest(t, u)
				u.restart(t)
			},
		},
		{
			name: "it is connected",
			then: func(t *testing.T, u *unanswered) {
				t.Helper()

				_, epoch := u.s.Connect(u.node.ID())
				require.NotZero(t, epoch)
			},
		},
		{
			name: "it connected once and went away",
			then: func(t *testing.T, u *unanswered) {
				t.Helper()

				_, epoch := u.s.Connect(u.node.ID())
				require.NotZero(t, epoch)

				_, err := u.s.Disconnect(u.node.ID(), epoch)
				require.NoError(t, err)
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			u := registerUnanswered(t)
			tt.then(t, u)

			var before types.NodeView
			if !tt.gone {
				before, _ = u.s.GetNodeByID(u.node.ID())
				require.True(t, before.Valid())
			}

			_, err := u.again(key.NewNode().Public())
			require.Error(t, err)

			if tt.refused != nil {
				tt.refused(t, err)
			} else {
				requireAlreadyUsed(t, err)
			}

			_, rotations := u.fake.recorded()
			assert.Empty(t, rotations, "a refusal asks the registry nothing")

			if tt.gone {
				assert.Zero(t, u.s.ListNodes().Len(), "and no node is made in its place")

				return
			}

			after, ok := u.s.GetNodeByID(u.node.ID())
			require.True(t, ok)
			assert.Equal(t, before.AsStruct(), after.AsStruct())
			assertNodeKey(t, u.s, u.node.ID(), u.firstKey)
		})
	}
}

// sendMapRequest is the least a device can do once it has its answer: one map
// request under its node key, carrying its disco key.
func sendMapRequest(t *testing.T, u *unanswered) {
	t.Helper()

	_, err := u.s.UpdateNodeFromMapRequest(u.node.ID(), tailcfg.MapRequest{
		NodeKey:  u.firstKey,
		DiscoKey: key.NewDisco().Public(),
	})
	require.NoError(t, err)
}

// TestReregisterUnansweredRefusesAnotherMachine: the key is refused to every
// machine but the one whose node it made.
func TestReregisterUnansweredRefusesAnotherMachine(t *testing.T) {
	u := registerUnanswered(t)

	_, _, err := u.s.HandleNodeFromPreAuthKey(
		registerRequest(u.pak, key.NewNode().Public()),
		key.NewMachine().Public(),
	)
	requireAlreadyUsed(t, err)

	assert.Equal(t, 1, u.s.ListNodes().Len())
	assertNodeKey(t, u.s, u.node.ID(), u.firstKey)
}

// TestReregisterUnansweredIsCounted: a node is let through
// [maxUnansweredReregistrations] times, and then refused as it was before.
func TestReregisterUnansweredIsCounted(t *testing.T) {
	require.Equal(t, 3, maxUnansweredReregistrations,
		"docs/registry-mode.md says how many")

	u := registerUnanswered(t)

	var last key.NodePublic

	for range maxUnansweredReregistrations {
		last = key.NewNode().Public()

		_, err := u.again(last)
		require.NoError(t, err)
	}

	_, err := u.again(key.NewNode().Public())
	requireAlreadyUsed(t, err)

	assertNodeKey(t, u.s, u.node.ID(), last)

	_, rotations := u.fake.recorded()
	assert.Len(t, rotations, maxUnansweredReregistrations)
}

// TestReregisterUnansweredIsCountedForEachNode: the count is a node's. One
// machine may hold a node for each of two users, and what one of them has
// used up is not taken from the other.
func TestReregisterUnansweredIsCountedForEachNode(t *testing.T) {
	u := registerUnanswered(t)

	// The same machine, registered again for a second user with a key of
	// that user's: a second node, with a count of its own.
	other := &unanswered{
		s:        u.s,
		fake:     u.fake,
		machine:  u.machine,
		firstKey: key.NewNode().Public(),
	}
	other.registerWith(t, u.s.CreateUserForTest("second-user"))
	require.NotEqual(t, u.node.ID(), other.node.ID())

	for range maxUnansweredReregistrations {
		_, err := u.again(key.NewNode().Public())
		require.NoError(t, err)
	}

	_, err := u.again(key.NewNode().Public())
	requireAlreadyUsed(t, err)

	otherKey := key.NewNode().Public()

	_, err = other.again(otherKey)
	require.NoError(t, err, "the second node has used none of its own")
	assertNodeKey(t, u.s, other.node.ID(), otherKey)
}

// TestReregisterUnansweredCountIsEmptyWhenTheHeadStarts: the count is kept in
// memory, so a head that starts again lets the node through again. The key's
// expiry is in the database, and still ends it.
func TestReregisterUnansweredCountIsEmptyWhenTheHeadStarts(t *testing.T) {
	u := registerUnanswered(t)

	for range maxUnansweredReregistrations {
		_, err := u.again(key.NewNode().Public())
		require.NoError(t, err)
	}

	_, err := u.again(key.NewNode().Public())
	requireAlreadyUsed(t, err)

	u.restart(t)

	afterRestart := key.NewNode().Public()

	_, err = u.again(afterRestart)
	require.NoError(t, err)
	assertNodeKey(t, u.s, u.node.ID(), afterRestart)

	require.NoError(t, u.s.ExpirePreAuthKey(u.pak.ID))

	_, err = u.again(key.NewNode().Public())

	pakErr, ok := errors.AsType[types.PAKError](err)
	require.True(t, ok, "want a refusal of the key, got %v", err)
	require.Equal(t, "authkey expired", pakErr.Error())

	assertNodeKey(t, u.s, u.node.ID(), afterRestart)
}

// TestReregisterUnansweredTheRegistryDoesNotRecord: a rotation the registry
// refuses, or is not there to record, leaves the node as it was under the node
// key it had. A refusal is answered as one, as for any rotation, and has used
// one of the three. Where the registry gave no answer the error is the head's
// own, and nothing has been used: however many times that happens, the device
// is let through when the registry is back.
func TestReregisterUnansweredTheRegistryDoesNotRecord(t *testing.T) {
	away := registry.New("http://127.0.0.1:1", "test-bearer")

	tests := []struct {
		name string
		fail func(u *unanswered)
		// refusal is what the device is told where the registry
		// refused. Empty where the error is the head's own.
		refusal string
		counted bool
	}{
		{
			"it refuses",
			func(u *unanswered) { u.fake.refusesRotation(http.StatusConflict) },
			"node key rotation refused by the registry", true,
		},
		{
			"it does not know the node",
			func(u *unanswered) { u.fake.refusesRotation(http.StatusNotFound) },
			"the registry does not know this node", true,
		},
		{
			"it refuses the head for asking too often",
			func(u *unanswered) { u.fake.refusesRotation(http.StatusTooManyRequests) },
			"", true,
		},
		{
			"it answers what the head has no meaning for",
			func(u *unanswered) { u.fake.refusesRotation(http.StatusBadRequest) },
			"", true,
		},
		{
			"it answers 500",
			func(u *unanswered) { u.fake.refusesRotation(http.StatusInternalServerError) },
			"", false,
		},
		{
			"it answers 503",
			func(u *unanswered) { u.fake.refusesRotation(http.StatusServiceUnavailable) },
			"", false,
		},
		{
			"it cannot be reached",
			func(u *unanswered) { u.s.SetRegistryHook(NewRegistryHook(away, nil)) },
			"", false,
		},
		{
			"the head has no call left to make",
			func(u *unanswered) {
				spent := func(context.Context) error { return registry.ErrBusy }
				u.s.SetRegistryHook(NewRegistryHook(registry.New(
					u.fake.server.URL, "test-bearer", registry.WithAdmission(spent),
				), nil))
			},
			"", false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			u := registerUnanswered(t)

			before, ok := u.s.GetNodeByID(u.node.ID())
			require.True(t, ok)

			beforeRow, err := u.s.DB().GetNodeByID(u.node.ID())
			require.NoError(t, err)

			tt.fail(u)

			// More than would be let through if they were counted,
			// where they are not.
			attempts := maxUnansweredReregistrations
			if !tt.counted {
				attempts += 2
			}

			for range attempts {
				node, err := u.again(key.NewNode().Public())
				require.Error(t, err)
				assert.False(t, node.Valid(), "no node is answered")

				pakErr, isPAK := errors.AsType[types.PAKError](err)
				require.Equal(t, tt.refusal != "", isPAK, "got %v", err)

				if isPAK {
					assert.Equal(t, tt.refusal, pakErr.Error())
				}

				require.NotErrorIs(t, err, gorm.ErrRecordNotFound)
			}

			after, ok := u.s.GetNodeByID(u.node.ID())
			require.True(t, ok)
			assert.Equal(t, before.AsStruct(), after.AsStruct())

			afterRow, err := u.s.DB().GetNodeByID(u.node.ID())
			require.NoError(t, err)
			assert.Equal(t, beforeRow.UpdatedAt, afterRow.UpdatedAt, "the row was not written")

			assertNodeKey(t, u.s, u.node.ID(), u.firstKey)

			// The registry is back.
			u.fake.refusesRotation(http.StatusNoContent)
			u.s.SetRegistryHook(NewRegistryHook(registry.New(u.fake.server.URL, "test-bearer"), nil))

			if tt.counted {
				_, err = u.again(key.NewNode().Public())
				requireAlreadyUsed(t, err)

				return
			}

			// All three are left, and no more than three.
			for range maxUnansweredReregistrations {
				_, err = u.again(key.NewNode().Public())
				require.NoError(t, err)
			}

			_, err = u.again(key.NewNode().Public())
			requireAlreadyUsed(t, err)
		})
	}
}

// sentBySomebodyGone is a request whose sender has gone.
func sentBySomebodyGone() RegisterOption {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	return FromRequest(ctx)
}

// TestReregisterUnansweredNotForASenderThatHasGone: the device gave up on one
// attempt and made another, which was answered. The first is handled late,
// before the device has sent a map request, and must not move the node off the
// node key the device was told it has.
func TestReregisterUnansweredNotForASenderThatHasGone(t *testing.T) {
	u := registerUnanswered(t)
	abandoned := key.NewNode().Public()
	answered := key.NewNode().Public()

	_, err := u.again(answered, FromRequest(t.Context()))
	require.NoError(t, err)

	_, err = u.again(abandoned, sentBySomebodyGone())
	requireAlreadyUsed(t, err)

	assertNodeKey(t, u.s, u.node.ID(), answered)

	node, found := u.s.GetNodeByNodeKey(answered)
	require.True(t, found, "a map request under the node key that was answered")
	assert.Equal(t, u.node.ID(), node.ID())

	_, rotations := u.fake.recorded()
	assert.Len(t, rotations, 1, "the registry is asked nothing for the other")
}

// TestReregisterUnansweredSendersThatHaveGoneAreNotCounted: attempts nobody
// waits for any more use none of what the live one needs.
func TestReregisterUnansweredSendersThatHaveGoneAreNotCounted(t *testing.T) {
	u := registerUnanswered(t)

	for range maxUnansweredReregistrations {
		_, err := u.again(key.NewNode().Public(), sentBySomebodyGone())
		requireAlreadyUsed(t, err)
	}

	for range maxUnansweredReregistrations {
		live := key.NewNode().Public()

		_, err := u.again(live, FromRequest(t.Context()))
		require.NoError(t, err)
		assertNodeKey(t, u.s, u.node.ID(), live)
	}
}

// TestReregisterUnansweredAsksForTheSenderUnderTheLock: an attempt may wait
// for the one before it, and its sender may go while it does.
func TestReregisterUnansweredAsksForTheSenderUnderTheLock(t *testing.T) {
	u := registerUnanswered(t)

	asked := 0

	_, err := u.again(key.NewNode().Public(), func(o *registerOptions) {
		o.abandoned = func() bool {
			asked++

			mu, ok := u.s.registerLocks.Load(u.machine)
			if assert.True(t, ok) && !assert.False(t, mu.TryLock(), "the machine's lock is held") {
				mu.Unlock()
			}

			return false
		}
	})
	require.NoError(t, err)
	assert.Equal(t, 1, asked)
}

// TestReregisterUnansweredSenderGoesWhileItWaits is the same with a request's
// context, which ends while the attempt waits for the machine's lock.
func TestReregisterUnansweredSenderGoesWhileItWaits(t *testing.T) {
	u := registerUnanswered(t)
	ctx, cancel := context.WithCancel(t.Context())
	unlock := u.s.lockRegistration(u.machine)
	refused := make(chan error, 1)

	// The options are read before the lock is asked for, so by the time the
	// second one is, the first has the context of a sender still there.
	arrived := make(chan struct{})
	request := FromRequest(ctx)

	go func() {
		_, err := u.again(key.NewNode().Public(), request, func(*registerOptions) {
			close(arrived)
		})
		refused <- err
	}()

	<-arrived
	cancel()
	unlock()

	requireAlreadyUsed(t, <-refused)
	assertNodeKey(t, u.s, u.node.ID(), u.firstKey)
}

// TestRegisterForASenderThatHasGone: only a node that is let through without a
// valid key needs its sender. A registration with a valid key is kept, and so
// is one under the node key the node has.
func TestRegisterForASenderThatHasGone(t *testing.T) {
	fake := newFakeRegistry(t)
	s, reusable, _ := registryTestState(t, fake)
	machine := key.NewMachine().Public()
	first := registerRequest(reusable, key.NewNode().Public())

	node, _, err := s.HandleNodeFromPreAuthKey(first, machine, sentBySomebodyGone())
	require.NoError(t, err, "a new node")

	_, _, err = s.HandleNodeFromPreAuthKey(first, machine, sentBySomebodyGone())
	require.NoError(t, err, "the same node key")

	rotated := key.NewNode().Public()

	_, _, err = s.HandleNodeFromPreAuthKey(
		registerRequest(reusable, rotated), machine, sentBySomebodyGone(),
	)
	require.NoError(t, err, "a rotation with a valid key")
	assertNodeKey(t, s, node.ID(), rotated)
}

// TestReregisterUnansweredHeardFromMeanwhile: the device is heard from after
// the attempt was let through and before the registry is asked to record it.
// The attempt is refused, the registry is asked nothing, and the row and the
// NodeStore hold the same node under the node key it had.
func TestReregisterUnansweredHeardFromMeanwhile(t *testing.T) {
	tests := []struct {
		name string
		// heard is the device being heard from. It returns once the
		// NodeStore knows, and closes done when all of it is over.
		heard func(t *testing.T, u *unanswered, done chan<- struct{})
	}{
		{
			"a map session",
			func(t *testing.T, u *unanswered, done chan<- struct{}) {
				t.Helper()

				_, epoch := u.s.Connect(u.node.ID())
				assert.NotZero(t, epoch)
				close(done)
			},
		},
		{
			// It writes the row, which has to wait for the attempt's
			// own write to end.
			"a map request",
			func(t *testing.T, u *unanswered, done chan<- struct{}) {
				t.Helper()

				go func() {
					defer close(done)

					_, err := u.s.UpdateNodeFromMapRequest(u.node.ID(), tailcfg.MapRequest{
						NodeKey:  u.firstKey,
						DiscoKey: key.NewDisco().Public(),
					})
					assert.NoError(t, err)
				}()

				assert.Eventually(t, func() bool {
					node, ok := u.s.GetNodeByID(u.node.ID())

					return ok && !node.DiscoKey().IsZero()
				}, 5*time.Second, time.Millisecond)
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			u := registerUnanswered(t)
			done := make(chan struct{})

			// The first write of the row from here on is the attempt's,
			// inside its transaction and before the registry is asked.
			var written atomic.Bool

			err := u.s.db.DB.Callback().Update().Before("gorm:update").
				Register("test:heard_from", func(*gorm.DB) {
					if written.CompareAndSwap(false, true) {
						tt.heard(t, u, done)
					}
				})
			require.NoError(t, err)

			_, err = u.again(key.NewNode().Public())
			requireAlreadyUsed(t, err)

			require.True(t, written.Load(), "it was let through as far as its write")
			<-done

			_, rotations := u.fake.recorded()
			assert.Empty(t, rotations, "the registry is asked nothing")

			assertNodeKey(t, u.s, u.node.ID(), u.firstKey)

			stored, ok := u.s.GetNodeByID(u.node.ID())
			require.True(t, ok)

			row, err := u.s.DB().GetNodeByID(u.node.ID())
			require.NoError(t, err)
			assert.Equal(t, stored.DiscoKey(), row.DiscoKey)
		})
	}
}
