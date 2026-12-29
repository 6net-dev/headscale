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

// viewerAndPeer is a store whose node 1 can see node 2, with both Worlds
// readable and a clock to age it by.
func viewerAndPeer(t *testing.T) *bench {
	t.Helper()

	peer := world("2", "acme", "reached", []string{reachedAddr})
	peer.Computer = true

	return newBench(t,
		world("1", "acme", "n1", []string{selfAddr},
			registry.Filter{Src: selfAddr + "/128", Dst: reachedAddr + "/128", Ports: []int{443}}),
		peer)
}

func buildViewer(t *testing.T, m *mapper) *tailcfg.MapResponse {
	t.Helper()

	resp := &tailcfg.MapResponse{Peers: []*tailcfg.Node{worldNode(2, "100.64.0.2")}}
	require.NoError(t, m.rewriteFromRegistry(types.NodeID(1), resp))

	return resp
}

// Every answer is judged the same for a held peer. With the stream down it is
// heard when the World is a minute old and asked about again: until then what
// is held speaks, and the first build after it drops the peer and announces
// the drop.
func TestRewriteDropsAHeldPeerOnEveryAnswer(t *testing.T) {
	for _, answer := range []error{registry.ErrUnknownNode, registry.ErrNotRendered, registry.ErrRemoved} {
		t.Run(answer.Error(), func(t *testing.T) {
			b := viewerAndPeer(t)
			require.Len(t, buildViewer(t, b.m).Peers, 1)

			b.store.fail("2", answer)

			b.run(defaultWorldTTL / 2)

			within := buildViewer(t, b.m)
			assert.Len(t, within.Peers, 1)
			assert.Empty(t, within.PeersRemoved)

			b.run(defaultWorldTTL)

			past := buildViewer(t, b.m)
			assert.Empty(t, past.Peers)
			assert.Equal(t, []tailcfg.NodeID{2}, past.PeersRemoved)

			worlds, _ := b.s.snapshot()
			assert.NotContains(t, worlds, types.NodeID(2), "a refused peer's World is no longer held as one")
		})
	}
}

// The same answers heard by a sweep.
func TestASweepDropsAHeldWorldOnEveryAnswer(t *testing.T) {
	for _, answer := range []error{registry.ErrUnknownNode, registry.ErrNotRendered, registry.ErrRemoved} {
		t.Run(answer.Error(), func(t *testing.T) {
			b := viewerAndPeer(t).hold()

			b.store.fail("2", answer)

			b.s.sweep(nil)
			b.run(time.Second)

			worlds, _ := b.s.snapshot()
			assert.NotContains(t, worlds, types.NodeID(2))
			assert.Equal(t, []tailcfg.NodeID{2}, buildViewer(t, b.m).PeersRemoved)
			assert.True(t, b.s.sweepSettled())
		})
	}
}

// An outage is not an answer, whichever way the World is read.
func TestAnOutageKeepsTheLastWorld(t *testing.T) {
	b := viewerAndPeer(t).hold()
	batcher := &Batcher{mapper: b.m}
	last := b.store.worlds["2"]

	b.store.fail("2", errRegistryDown)

	b.s.sweep(nil)
	b.run(2 * defaultWorldTTL)

	assert.Equal(t, last, b.s.view(2, 0).world)
	assert.LessOrEqual(t, b.store.callsFor("2"), 2*int(defaultWorldTTL/worldRetryMax)+6,
		"the outage is asked about once every five seconds at most")

	resp := buildViewer(t, b.m)
	assert.Len(t, resp.Peers, 1)
	assert.Empty(t, resp.PeersRemoved)

	assert.True(t, batcher.IsComputer(2))

	own, err := b.m.fetchWorld(2)
	require.NoError(t, err)
	assert.Equal(t, last, own)
}

func TestIsComputerIsFalseOnceARemovedNodesWorldIsAskedAbout(t *testing.T) {
	b := viewerAndPeer(t)
	batcher := &Batcher{mapper: b.m}
	require.True(t, batcher.IsComputer(2))

	b.store.fail("2", registry.ErrRemoved)

	b.run(defaultWorldTTL / 2)
	assert.True(t, batcher.IsComputer(2), "with the stream down the bound is the World's age")

	b.run(defaultWorldTTL)
	assert.False(t, batcher.IsComputer(2))
	assert.False(t, batcher.IsComputer(2))
}

// Removal is authority to refuse a node its own last World: the response is
// withheld, uncounted, and the World is no longer held, so every other reader
// of it agrees.
func TestRewriteRefusesARemovedNodeItsOwnWorld(t *testing.T) {
	for _, tt := range []struct {
		name string
		held bool
	}{
		{"held", true},
		{"not held", false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			b := viewerAndPeer(t)
			if tt.held {
				b.hold()
			}

			b.store.fail("2", registry.ErrRemoved)

			if tt.held {
				b.s.changed(2, 2)
				b.s.reads.Wait()
			}

			before := testutil.ToFloat64(registryRewriteWithheld)

			err := b.m.rewriteFromRegistry(2, &tailcfg.MapResponse{Node: worldNode(2, "100.64.0.2")})
			require.ErrorIs(t, err, registry.ErrRemoved)
			assert.NotContains(t, err.Error(), "unreachable")

			assert.InDelta(t, before, testutil.ToFloat64(registryRewriteWithheld), 0.0,
				"the count is of a registry that could not be read, and this one answered")

			assert.Nil(t, b.s.view(2, 0).world)
			assert.False(t, (&Batcher{mapper: b.m}).IsComputer(2))
		})
	}
}

// An outage keeps a node its own last World; the registry saying there is
// none closes it; and a node with nothing held is withheld and counted in
// every case.
func TestRewriteServesANodeItsOwnLastWorldThroughAnOutage(t *testing.T) {
	for _, failure := range []error{registry.ErrUnknownNode, registry.ErrNotRendered, errRegistryDown} {
		t.Run(failure.Error(), func(t *testing.T) {
			b := viewerAndPeer(t).hold()

			b.store.fail("2", failure)
			b.s.changed(2, 2)
			b.s.reads.Wait()

			before := testutil.ToFloat64(registryRewriteWithheld)

			resp := &tailcfg.MapResponse{
				Node:          worldNode(2, "100.64.0.2"),
				PacketFilters: map[string][]tailcfg.FilterRule{"base": {{SrcIPs: []string{"*"}}}},
			}
			require.NoError(t, b.m.rewriteFromRegistry(2, resp))
			assert.Equal(t, []string{reachedAddr + "/128"}, prefixes(t, resp.Node))
			assert.InDelta(t, before, testutil.ToFloat64(registryRewriteWithheld), 0.0)

			// Node 2's last World holds no filters of its own, so a closed
			// map and an open one differ only in what a build with peers
			// would show; the cases above assert that. Here: nothing held.
			b.s.forget(2)

			err := b.m.rewriteFromRegistry(2, &tailcfg.MapResponse{Node: worldNode(2, "100.64.0.2")})
			require.ErrorIs(t, err, failure)
			assert.InDelta(t, before+1, testutil.ToFloat64(registryRewriteWithheld), 0.0)
		})
	}
}
