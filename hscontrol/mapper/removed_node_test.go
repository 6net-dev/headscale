package mapper

import (
	"testing"
	"time"

	"github.com/juanfont/headscale/hscontrol/registry"
	"github.com/juanfont/headscale/hscontrol/types"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"tailscale.com/tailcfg"
)

// viewerAndPeer is a mapper whose node 1 can see node 2, with both Worlds
// readable and a clock to age the cache by.
func viewerAndPeer() (*mapper, *fakeWorlds, *clock) {
	peer := world("2", "acme", "reached", []string{reachedAddr})
	peer.Computer = true

	store := newFakeWorlds(map[string]*registry.World{
		"1": world("1", "acme", "n1", []string{selfAddr},
			registry.Filter{Src: selfAddr + "/128", Dst: reachedAddr + "/128", Ports: []int{443}}),
		"2": peer,
	})

	tick := &clock{at: time.Now()}
	m := newTestMapper(store)
	m.now = tick.now

	return m, store, tick
}

func buildViewer(t *testing.T, m *mapper) *tailcfg.MapResponse {
	t.Helper()

	resp := &tailcfg.MapResponse{Peers: []*tailcfg.Node{worldNode(2, "100.64.0.2")}}
	require.NoError(t, m.rewriteFromRegistry(types.NodeID(1), resp))

	return resp
}

// Every answer is judged the same for a cached peer: inside the TTL the cache
// speaks, and the first build past it drops the peer and announces the drop.
func TestRewriteDropsACachedPeerOnEveryAnswer(t *testing.T) {
	for _, answer := range []error{registry.ErrUnknownNode, registry.ErrNotRendered, registry.ErrRemoved} {
		t.Run(answer.Error(), func(t *testing.T) {
			m, store, tick := viewerAndPeer()
			require.Len(t, buildViewer(t, m).Peers, 1)

			store.errs["2"] = answer

			tick.advance(defaultWorldTTL / 2)

			within := buildViewer(t, m)
			assert.Len(t, within.Peers, 1)
			assert.Empty(t, within.PeersRemoved)

			tick.advance(defaultWorldTTL)

			past := buildViewer(t, m)
			assert.Empty(t, past.Peers)
			assert.Equal(t, []tailcfg.NodeID{2}, past.PeersRemoved)

			cached, _ := m.cachedWorld(2)
			assert.Nil(t, cached, "a refused peer is forgotten")
		})
	}
}

func TestRefreshWorldsForgetsACachedWorldOnEveryAnswer(t *testing.T) {
	for _, answer := range []error{registry.ErrUnknownNode, registry.ErrNotRendered, registry.ErrRemoved} {
		t.Run(answer.Error(), func(t *testing.T) {
			m, store, _ := viewerAndPeer()
			m.cacheWorld(2, store.worlds["2"])

			store.errs["2"] = answer

			m.refreshWorlds(t.Context())

			cached, _ := m.cachedWorld(2)
			assert.Nil(t, cached)
		})
	}
}

// An outage is not an answer, whichever way the World is read.
func TestAnOutageKeepsTheLastWorld(t *testing.T) {
	m, store, tick := viewerAndPeer()
	b := &Batcher{mapper: m}
	last := store.worlds["2"]

	m.cacheWorld(2, last)

	store.errs["2"] = errRegistryDown

	tick.advance(2 * defaultWorldTTL)

	m.refreshWorlds(t.Context())

	cached, fresh := m.cachedWorld(2)
	assert.Equal(t, last, cached)
	assert.True(t, fresh, "the outage is asked about once per TTL")

	tick.advance(2 * defaultWorldTTL)

	resp := buildViewer(t, m)
	assert.Len(t, resp.Peers, 1)
	assert.Empty(t, resp.PeersRemoved)

	tick.advance(2 * defaultWorldTTL)
	assert.True(t, b.IsComputer(2))

	own, err := m.fetchWorld(2)
	require.NoError(t, err)
	assert.Equal(t, last, own)
}

func TestIsComputerIsFalseOnceARemovedNodesWorldAges(t *testing.T) {
	m, store, tick := viewerAndPeer()
	b := &Batcher{mapper: m}
	require.True(t, b.IsComputer(2))

	store.errs["2"] = registry.ErrRemoved

	tick.advance(defaultWorldTTL / 2)
	assert.True(t, b.IsComputer(2), "the bound is the cache's age")

	tick.advance(defaultWorldTTL)
	assert.False(t, b.IsComputer(2))
	assert.False(t, b.IsComputer(2))
}

// Only removal is authority to refuse a node its own last World. The entry is
// forgotten too, however fresh, so every other reader of it agrees.
func TestRewriteRefusesARemovedNodeItsOwnWorld(t *testing.T) {
	for _, tt := range []struct {
		name   string
		cached bool
	}{
		{"cached", true},
		{"not cached", false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			m, store, _ := viewerAndPeer()
			if tt.cached {
				m.cacheWorld(2, store.worlds["2"])
			}

			store.errs["2"] = registry.ErrRemoved
			before := testutil.ToFloat64(registryRewriteWithheld)

			err := m.rewriteFromRegistry(2, &tailcfg.MapResponse{Node: worldNode(2, "100.64.0.2")})
			require.ErrorIs(t, err, registry.ErrRemoved)
			assert.NotContains(t, err.Error(), "unreachable")

			assert.InDelta(t, before, testutil.ToFloat64(registryRewriteWithheld), 0.0,
				"the count is of a registry that could not be read, and this one answered")

			cached, _ := m.cachedWorld(2)
			assert.Nil(t, cached)
			assert.False(t, (&Batcher{mapper: m}).IsComputer(2))
		})
	}
}

// Neither of the other answers is removal, so a node keeps its own last World
// through both, and one with none is withheld and counted as in an outage.
func TestRewriteServesANodeItsOwnLastWorldUnlessRemoved(t *testing.T) {
	for _, failure := range []error{registry.ErrUnknownNode, registry.ErrNotRendered, errRegistryDown} {
		t.Run(failure.Error(), func(t *testing.T) {
			m, store, tick := viewerAndPeer()
			m.cacheWorld(2, store.worlds["2"])

			store.errs["2"] = failure

			tick.advance(2 * defaultWorldTTL)

			before := testutil.ToFloat64(registryRewriteWithheld)

			resp := &tailcfg.MapResponse{Node: worldNode(2, "100.64.0.2")}
			require.NoError(t, m.rewriteFromRegistry(2, resp))
			assert.Equal(t, []string{reachedAddr + "/128"}, prefixes(t, resp.Node))
			assert.InDelta(t, before, testutil.ToFloat64(registryRewriteWithheld), 0.0)

			m.invalidateWorld(2)

			err := m.rewriteFromRegistry(2, &tailcfg.MapResponse{Node: worldNode(2, "100.64.0.2")})
			require.ErrorIs(t, err, failure)
			assert.InDelta(t, before+1, testutil.ToFloat64(registryRewriteWithheld), 0.0)
		})
	}
}
