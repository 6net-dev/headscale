package mapper

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/juanfont/headscale/hscontrol/registry"
	"github.com/juanfont/headscale/hscontrol/types"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"tailscale.com/tailcfg"
)

// Three ways a read can fail to give a World, which the store tells apart.
var (
	// errLimited: the registry's own "not now".
	errLimited = registry.ErrRateLimited

	// errFault: something answered, and not about the node.
	errFault = &registry.StatusError{Call: "world", Status: 503}
)

// bench is a store on a hand-wound clock, with a registry that can be made
// to refuse and a record of who was woken.
type bench struct {
	t     *testing.T
	store *fakeWorlds
	m     *mapper
	s     *worldStore
	tick  *clock

	// beat is how often the change stream says something, on the bench's
	// clock, and zero for a stream that says nothing.
	beat    time.Duration
	sinceIt time.Duration

	mu    sync.Mutex
	woken []types.NodeID
	gone  []types.NodeID
}

// keepalive is what the registry's stream says when it has nothing to say.
const keepalive = 15 * time.Second

// speaking has the change stream deliver a line every `every` of the bench's
// clock from here on: a heartbeat every [keepalive], or events one after
// another.
func (b *bench) speaking(every time.Duration) *bench {
	b.beat = every
	b.sinceIt = 0

	return b
}

func newBench(t *testing.T, worlds ...*registry.World) *bench {
	t.Helper()

	held := map[string]*registry.World{}
	for _, world := range worlds {
		held[world.HeadNodeID] = world
	}

	b := &bench{t: t, store: newFakeWorlds(held), tick: &clock{at: time.Unix(1_800_000_000, 0)}}
	b.m = newTestMapper(b.store)
	b.s = b.m.worlds
	b.s.now = b.tick.now
	b.s.wake = func(nodes []types.NodeID) {
		b.mu.Lock()
		defer b.mu.Unlock()

		b.woken = append(b.woken, nodes...)
	}
	b.s.removed = func(nodeID types.NodeID) {
		b.mu.Lock()
		defer b.mu.Unlock()

		b.gone = append(b.gone, nodeID)
	}

	return b
}

// hold gives the store every World the registry has, as read.
func (b *bench) hold() *bench {
	b.t.Helper()

	for key, world := range b.store.worlds {
		var id uint64

		_, err := fmt.Sscan(key, &id)
		require.NoError(b.t, err)

		b.s.seed(types.NodeID(id), world)
	}

	return b
}

// run winds the clock on by d, pumping twice a pace as the store's own loop
// does, and letting every read land before time moves again.
func (b *bench) run(d time.Duration) {
	b.t.Helper()

	step := b.s.pace / 2

	for elapsed := time.Duration(0); elapsed < d; elapsed += step {
		b.s.reads.Wait()
		b.s.pump()
		b.s.reads.Wait()
		b.tick.advance(step)

		if b.beat > 0 {
			if b.sinceIt += step; b.sinceIt >= b.beat {
				b.sinceIt = 0

				b.s.streamLine()
			}
		}
	}
}

// wakes is who has been woken since it was last asked.
func (b *bench) wakes() []types.NodeID {
	b.s.reads.Wait()

	b.mu.Lock()
	defer b.mu.Unlock()

	out := b.woken
	b.woken = nil

	return out
}

func (b *bench) closed(nodeID types.NodeID) bool {
	return b.s.view(nodeID, 0).closed
}

// marked is whether a node is marked closed in the store. Unlike [bench.closed]
// it builds no map for the node, which is itself a reason to ask the registry
// about it.
func (b *bench) marked(nodeID types.NodeID) bool {
	b.s.mu.Lock()
	defer b.s.mu.Unlock()

	return b.s.entries[nodeID].closed
}

func (b *bench) revision(nodeID types.NodeID) int64 {
	return revisionOf(b.s.view(nodeID, 0).world)
}

// full is a whole map for one node as the head builds it before the rewrite.
func (b *bench) full(nodeID types.NodeID, peers ...int64) *tailcfg.MapResponse {
	b.t.Helper()

	resp := &tailcfg.MapResponse{
		Node:          worldNode(int64(nodeID), "100.64.0.9"), //nolint:gosec // test node ids are small
		PacketFilters: map[string][]tailcfg.FilterRule{"base": {{SrcIPs: []string{"*"}}}},
	}

	for _, peer := range peers {
		resp.Peers = append(resp.Peers, worldNode(peer, "100.64.0.8"))
	}

	require.NoError(b.t, b.m.rewriteFromRegistry(nodeID, resp))

	return resp
}

// at is a copy of a World at another revision, optionally changed.
func at(world *registry.World, revision int64, change ...func(*registry.World)) *registry.World {
	next := *world
	next.Revision = revision

	for _, fn := range change {
		fn(&next)
	}

	return &next
}

// pathTo is a path from the gateway to one address.
func pathTo(dst string) registry.Filter {
	return registry.Filter{Src: gatewayAddr + "/128", Dst: dst + "/128", Ports: []int{443}}
}

// gatewayAndTwo is a gateway (1) with a path to each of two devices (2, 3),
// each of which has the path back.
func gatewayAndTwo() []*registry.World {
	return []*registry.World{
		world("1", "acme", "gw", []string{gatewayAddr},
			pathTo(reachedAddr), pathTo(unreachedddr)),
		world("2", "acme", "two", []string{reachedAddr}, pathTo(reachedAddr)),
		world("3", "acme", "three", []string{unreachedddr}, pathTo(unreachedddr)),
	}
}

// # Reads follow the change stream

// An event names a node: the node is read once, and woken when the read lands.
func TestAChangeReadsTheNodeOnceAndWakesIt(t *testing.T) {
	b := newBench(t, gatewayAndTwo()...).hold()

	b.store.give(at(b.store.worlds["2"], 2))
	b.s.changed(2, 2)

	assert.Equal(t, []types.NodeID{2}, b.wakes())
	assert.Equal(t, 1, b.store.totalCalls(), "one event is one read, of the node it names")
	assert.EqualValues(t, 2, b.revision(2))

	// And no build after it asks again.
	b.full(1, 2, 3)
	b.full(2, 1)
	assert.Equal(t, 1, b.store.totalCalls())
}

// An event that names nothing the head does not hold reads nothing: one sent
// again, one that is a duplicate, and one that arrives after a read has already
// carried what it announces.
func TestAReplayedOrDuplicateEventReadsNothing(t *testing.T) {
	b := newBench(t, gatewayAndTwo()...)
	b.store.give(at(b.store.worlds["2"], 5))
	b.hold()

	// The read that follows the first event carries all three changes.
	b.store.give(at(b.store.worlds["2"], 7))
	b.s.changed(2, 5) // what is held, named again
	b.s.changed(2, 6)

	require.Equal(t, []types.NodeID{2}, b.wakes())
	require.Equal(t, 1, b.store.callsFor("2"))

	for _, revision := range []int64{6, 7, 7} {
		b.s.changed(2, revision)
	}

	assert.Empty(t, b.wakes())
	assert.Equal(t, 1, b.store.callsFor("2"))

	// The same again, arriving while the read of a later one is still out:
	// still one read.
	b.store.gate("2")
	b.store.give(at(b.store.worlds["2"], 9))

	for _, revision := range []int64{8, 9, 9} {
		b.s.changed(2, revision)
	}

	b.store.release("2")

	assert.Equal(t, []types.NodeID{2}, b.wakes())
	assert.Equal(t, 2, b.store.callsFor("2"))
	assert.EqualValues(t, 9, b.revision(2))
}

// Revisions only rise. A stream that names a lower one than it named before,
// or than the head holds for a node it has not named yet, is a registry that
// was restored to an earlier state: what it holds at the lower number is not
// what the head read at the higher one, so the event is read.
func TestAnEventThatStepsBackIsRead(t *testing.T) {
	withdrawn := func(w *registry.World) { w.Filters = nil }

	t.Run("below the last revision the stream named", func(t *testing.T) {
		b := newBench(t, gatewayAndTwo()...).hold()

		b.store.give(at(b.store.worlds["2"], 9))
		b.s.changed(2, 9)
		require.Equal(t, []types.NodeID{2}, b.wakes())

		// Restored to revision 4, and then a path is withdrawn at 5.
		b.store.give(at(b.store.worlds["2"], 5, withdrawn))
		b.s.changed(2, 5)

		assert.Equal(t, []types.NodeID{2}, b.wakes())
		assert.EqualValues(t, 5, b.revision(2))
		assert.Empty(t, b.full(2, 1).Peers, "the withdrawal is served")
		assert.False(t, b.s.entries[2].named)

		// From there the lower numbers are the stream's own again.
		b.s.changed(2, 5)
		assert.Empty(t, b.wakes())
		assert.Equal(t, 2, b.store.callsFor("2"))
	})

	t.Run("below what is held for a node the stream has not named", func(t *testing.T) {
		for name, held := range map[string]func(b *bench, world *registry.World){
			"read": func(b *bench, world *registry.World) { b.s.seed(2, world) },
			"off the disk": func(b *bench, world *registry.World) {
				b.s.load(map[types.NodeID]*registry.World{2: world}, WorldMarks{})
			},
		} {
			t.Run(name, func(t *testing.T) {
				b := newBench(t, gatewayAndTwo()...)
				held(b, at(b.store.worlds["2"], 9))

				b.store.give(at(b.store.worlds["2"], 5, withdrawn))
				b.s.changed(2, 5)

				assert.Equal(t, []types.NodeID{2}, b.wakes())
				assert.EqualValues(t, 5, b.revision(2))
				assert.Equal(t, 1, b.store.callsFor("2"))
			})
		}
	})

	t.Run("an event that steps back while a read is out is not left waiting", func(t *testing.T) {
		b := newBench(t, gatewayAndTwo()...).hold()

		b.store.fail("2", errRegistryDown)
		b.s.changed(2, 9)
		b.s.reads.Wait()
		require.True(t, b.s.entries[2].named)

		b.store.give(at(b.store.worlds["2"], 5, withdrawn))
		b.s.changed(2, 5)
		b.run(time.Second)

		assert.EqualValues(t, 5, b.revision(2))
		assert.False(t, b.s.entries[2].named, "and revision 9 is not waited for")
	})
}

// Two changes inside one read: the second event arrives while the read the
// first one started is out, and that read is answered with the document as it
// stood when it began. The node is read again, at once, and is not left a
// revision behind.
func TestTwoChangesInsideOneReadAreBothRead(t *testing.T) {
	b := newBench(t, gatewayAndTwo()...).hold()

	b.store.gate("2")

	b.store.give(at(b.store.worlds["2"], 2))
	b.s.changed(2, 2)

	// Wait for the first read to be out before the second change is made.
	require.Eventually(t, func() bool { return b.store.callsFor("2") == 1 }, time.Second, time.Millisecond)

	b.store.give(at(b.store.worlds["2"], 3))
	b.s.changed(2, 3)

	b.store.release("2")

	b.s.reads.Wait()

	assert.EqualValues(t, 3, b.revision(2))
	assert.Equal(t, 2, b.store.callsFor("2"), "the read that began before the second change does not cover it")
	assert.False(t, b.s.entries[2].named)
}

// An event that names no revision cannot be compared with anything, so only a
// read that begins after it covers it.
func TestAnEventWithNoRevisionIsCoveredOnlyByALaterRead(t *testing.T) {
	b := newBench(t, gatewayAndTwo()...).hold()

	b.store.gate("2")

	b.s.changed(2, 0)
	require.Eventually(t, func() bool { return b.store.callsFor("2") == 1 }, time.Second, time.Millisecond)

	b.store.give(at(b.store.worlds["2"], 5))
	b.s.changed(2, 0)

	b.store.release("2")

	b.s.reads.Wait()

	assert.Equal(t, 2, b.store.callsFor("2"))
	assert.EqualValues(t, 5, b.revision(2))
}

// The registry is the authority on what a World is. A revision that goes
// backwards is a registry that was restored: an old event is still a replay,
// but any read is believed, and a read that began after an event settles it
// whatever revision it carries — the head does not wait for a number the
// registry may never reach again.
func TestARevisionThatGoesBackwardsIsServedAndSettles(t *testing.T) {
	b := newBench(t, gatewayAndTwo()...)
	b.store.give(at(b.store.worlds["2"], 9))
	b.hold()

	restored := at(b.store.worlds["2"], 4, func(w *registry.World) { w.Filters = nil })
	b.store.give(restored)

	// The stream names a revision above what the restored registry holds.
	b.s.changed(2, 12)

	assert.Equal(t, []types.NodeID{2}, b.wakes())
	assert.EqualValues(t, 4, b.revision(2), "the registry's answer stands")
	assert.False(t, b.s.entries[2].named, "and the node is not left waiting for revision 12")

	b.run(30 * time.Second)
	assert.Equal(t, 1, b.store.callsFor("2"), "nor asked about again")
}

// A node whose name or address moved is news for the nodes that can see it:
// they are woken too, and build from what is held. A node whose paths moved is
// news for nobody but itself.
func TestAChangeWakesTheNodesThatSeeItOnlyWhenWhatTheySeeMoved(t *testing.T) {
	b := newBench(t, gatewayAndTwo()...).hold()

	b.store.give(at(b.store.worlds["2"], 2, func(w *registry.World) { w.Filters = nil }))
	b.s.changed(2, 2)
	assert.Equal(t, []types.NodeID{2}, b.wakes(), "paths are the node's own business")

	b.store.give(at(b.store.worlds["2"], 3, func(w *registry.World) {
		w.Names = []registry.Name{{Org: "acme", Label: "renamed"}}
	}))
	b.s.changed(2, 3)
	assert.Equal(t, []types.NodeID{2, 1}, b.wakes(), "the gateway shows node 2 by name")

	assert.Equal(t, "renamed.acme."+baseDomain+".", b.full(1, 2, 3).Peers[0].Name)
	assert.Equal(t, 2, b.store.totalCalls(), "and waking it cost no read")
}

// # A refused read

// The dropped peer. An event names a peer, and the read of it is refused. A
// full map built meanwhile must still list the peer, as last seen: a peer left
// out of a full map is a peer the client removes, so a refused read would cut
// a device off from a peer nothing has taken away.
func TestAPeerWhoseReadIsRefusedStaysInAFullMap(t *testing.T) {
	for name, refusal := range map[string]error{
		"refused": errLimited, "faulted": errFault, "unreached": errRegistryDown,
	} {
		t.Run(name, func(t *testing.T) {
			b := newBench(t, gatewayAndTwo()...).hold()

			b.store.fail("2", refusal)
			b.s.changed(2, 2)
			b.s.reads.Wait()

			resp := b.full(1, 2, 3)

			assert.Equal(t, []int64{2, 3}, peerIDs(resp.Peers))
			assert.Empty(t, resp.PeersRemoved)
			assert.Equal(t, []string{reachedAddr + "/128"}, prefixes(t, resp.Peers[0]))
		})
	}
}

// A refused read keeps the node's last World and is tried again, backing off:
// a quarter of a second, then doubling to five.
func TestARefusedReadKeepsTheWorldAndBacksOff(t *testing.T) {
	b := newBench(t, gatewayAndTwo()...).hold()
	b.s.grace = 0

	b.store.fail("2", errRegistryDown)
	b.s.changed(2, 2)
	b.s.reads.Wait()

	var asked []time.Duration

	started := b.tick.now()
	calls := b.store.callsFor("2")

	for b.tick.now().Sub(started) < 20*time.Second {
		b.run(b.s.pace / 2)

		if now := b.store.callsFor("2"); now != calls {
			calls = now

			asked = append(asked, b.tick.now().Sub(started).Round(250*time.Millisecond))
		}
	}

	assert.Equal(t, []time.Duration{
		250 * time.Millisecond, 750 * time.Millisecond, 1750 * time.Millisecond,
		3750 * time.Millisecond, 7750 * time.Millisecond, 12750 * time.Millisecond, 17750 * time.Millisecond,
	}, asked)

	assert.EqualValues(t, 1, b.revision(2), "served as last seen throughout")
	assert.Len(t, b.full(2, 1).Peers, 1)

	// And when the registry gives it, the node is woken.
	b.wakes()
	b.store.give(at(b.store.worlds["2"], 2))
	b.run(6 * time.Second)

	assert.Equal(t, []types.NodeID{2}, b.wakes())
	assert.EqualValues(t, 2, b.revision(2))
}

// Events for a node whose read is failing do not become reads. The first event
// is read at once; a hundred more that arrive while the registry is refusing
// leave the node with its paced retries.
func TestEventsForANodeBeingRefusedAreNotEachRead(t *testing.T) {
	b := newBench(t, gatewayAndTwo()...).hold()

	b.store.fail("2", errLimited)
	b.s.changed(2, 2)
	b.s.reads.Wait()
	require.Equal(t, 1, b.store.callsFor("2"))

	for revision := int64(3); revision < 103; revision++ {
		b.s.changed(2, revision)
		b.s.reads.Wait()
	}

	assert.Equal(t, 1, b.store.callsFor("2"), "no event after the first was read at once")

	b.run(2 * time.Second)
	assert.Equal(t, 4, b.store.callsFor("2"), "the retries at 250ms, 750ms and 1.75s, and no more")

	// The read that lands is the read of the latest of them.
	b.store.give(at(b.store.worlds["2"], 102))
	b.run(3 * time.Second)

	assert.EqualValues(t, 102, b.revision(2))
	assert.False(t, b.s.entries[2].named)
}

// The retries are not themselves a flood. Every node is named at once and the
// registry refuses everything: after one read each, the head asks no more than
// eight times a second however many nodes it holds, and whatever the registry
// is refusing with.
func TestAHeadRefusedEverythingAsksEightTimesASecondAtMost(t *testing.T) {
	const ceiling = int(time.Minute/worldReadPace) + 1

	for _, nodes := range []int{40, 1000} {
		for name, refusal := range map[string]error{
			"refused": errLimited, "faulted": errFault, "unreached": errRegistryDown,
		} {
			t.Run(fmt.Sprintf("%d nodes %s", nodes, name), func(t *testing.T) {
				b := newBench(t)

				for id := range nodes {
					key := registry.NodeID(uint64(id + 1))
					b.store.worlds[key] = world(key, "acme", "n", []string{selfAddr})
				}

				b.hold()
				b.s.feedConnected(true)
				b.speaking(keepalive).run(time.Second)
				require.Zero(t, b.store.totalCalls(), "nothing is asked of a registry that has said nothing")

				b.store.failEvery(refusal)

				for id := range nodes {
					b.s.changed(types.NodeID(id+1), 2)
				}

				b.s.reads.Wait()

				first := b.store.totalCalls()
				assert.Equal(t, min(nodes, types.DefaultRegistryReadBurst), first,
					"one read for each event, as far as the budget goes")
				assert.LessOrEqual(t, b.store.peakInFlight(), worldReaders)

				before := b.store.totalCalls()

				for minute := 1; minute <= 3; minute++ {
					b.run(time.Minute)

					asked := b.store.totalCalls() - before
					before = b.store.totalCalls()

					t.Logf("%d nodes, every read %s: %d first reads, then %d in minute %d",
						nodes, name, first, asked, minute)

					assert.LessOrEqual(t, asked, ceiling)
				}
			})
		}
	}
}

// The same ceiling holds for a head that restarts with every World on disk and
// a registry that refuses everything: nothing is read but under the pace,
// except the one read a map build waits for.
func TestARestartedHeadRefusedEverythingAsksEightTimesASecondAtMost(t *testing.T) {
	const (
		nodes   = 1000
		ceiling = int(time.Minute/worldReadPace) + 1
	)

	b := newBench(t)
	disk := map[types.NodeID]*registry.World{}

	for id := range nodes {
		key := registry.NodeID(uint64(id + 1))
		disk[types.NodeID(id+1)] = world(key, "acme", "n", []string{selfAddr})
	}

	b.store.failEvery(errLimited)
	b.s.load(disk, WorldMarks{})

	b.run(time.Minute)
	assert.LessOrEqual(t, b.store.totalCalls(), ceiling)

	// Forty nodes the reader has not reached yet connect. Each one's build
	// waits for one read of it, is refused, and is served from the disk;
	// a second build of each asks nothing.
	before := b.store.totalCalls()

	for range 2 {
		for id := nodes - 40; id < nodes; id++ {
			resp := b.full(types.NodeID(id + 1))
			assert.Equal(t, []string{selfAddr + "/128"}, prefixes(t, resp.Node))
		}
	}

	b.s.reads.Wait()
	assert.Equal(t, 40, b.store.totalCalls()-before, "a build waits for one read of its node, once")

	before = b.store.totalCalls()

	b.run(time.Minute)
	assert.LessOrEqual(t, b.store.totalCalls()-before, ceiling)
}

// # The grace

// The registry is there and refuses one node's changed World for 31 seconds.
// That node keeps its last World for the grace and is then closed: its own
// addresses and names, no peers, no filters. No other node is touched. When
// the read lands the node is opened again and woken.
//
// A fault is the same when the stream says something between one read and
// the next, which is what tells the head that it is the registry failing.
func TestARefusedChangeClosesThatNodeAfterTheGraceAndNoOther(t *testing.T) {
	for name, refusal := range map[string]error{"refused": errLimited, "faulted": errFault} {
		t.Run(name, func(t *testing.T) {
			b := newBench(t, gatewayAndTwo()...).hold()
			b.s.feedConnected(true)
			b.speaking(worldReadPace / 2).run(time.Second)

			b.store.fail("2", refusal)
			b.s.changed(2, 2)

			b.run(29500 * time.Millisecond)
			require.False(t, b.closed(2), "inside the grace the node keeps its last World")
			assert.Len(t, b.full(2, 1).Peers, 1)
			assert.Empty(t, b.wakes())

			b.run(time.Second)
			require.True(t, b.closed(2), "past it the node is closed")
			assert.Equal(t, []types.NodeID{2}, b.wakes())

			shut := b.full(2, 1)
			assert.Empty(t, shut.Peers)
			assert.Equal(t, []tailcfg.NodeID{1}, shut.PeersRemoved)
			assert.Equal(t, map[string][]tailcfg.FilterRule{"base": {}}, shut.PacketFilters)
			assert.Equal(t, []string{reachedAddr + "/128"}, prefixes(t, shut.Node))

			for _, other := range []types.NodeID{1, 3} {
				assert.False(t, b.closed(other))
			}

			assert.Len(t, b.full(3, 1).Peers, 1)
			assert.Len(t, b.full(1, 2, 3).Peers, 2, "the gateway still lists the closed node")

			b.s.pump()
			assert.InDelta(t, 1, testutil.ToFloat64(registryWorldsClosed), 0)

			// The registry gives it at 31 seconds.
			b.store.give(at(b.store.worlds["2"], 2))
			b.run(1500 * time.Millisecond)

			require.False(t, b.closed(2))
			assert.Equal(t, []types.NodeID{2}, b.wakes())
			assert.Len(t, b.full(2, 1).Peers, 1)

			b.s.pump()
			assert.InDelta(t, 0, testutil.ToFloat64(registryWorldsClosed), 0)
		})
	}
}

// A closed node is asked about a second after it is closed, and then at twice
// the wait each time it is refused again, up to thirty seconds: a registry that
// goes on refusing is asked less and less about a node it will not give.
func TestAClosedNodeIsAskedAboutLessOftenWhileItIsRefused(t *testing.T) {
	b := newBench(t, gatewayAndTwo()...).hold()
	b.s.feedConnected(true)
	b.run(time.Second)

	b.store.fail("2", errLimited)
	b.s.changed(2, 2)
	b.run(30500 * time.Millisecond)
	require.True(t, b.closed(2))

	// Closed at 30 s: asked at 1, 3, 7, 15, 31 and 61 seconds after.
	for _, step := range []struct {
		after time.Duration
		calls int
	}{{2 * time.Second, 1}, {2 * time.Second, 2}, {4 * time.Second, 3}, {8 * time.Second, 4}, {16 * time.Second, 5}, {30 * time.Second, 6}} {
		calls := b.store.callsFor("2")
		b.run(step.after)
		assert.Equal(t, 1, b.store.callsFor("2")-calls, "the %d. retry", step.calls)
	}

	require.True(t, b.closed(2))

	b.store.give(at(b.store.worlds["2"], 2))
	b.run(30 * time.Second)

	assert.False(t, b.closed(2))
}

// A closed node is woken when its read lands even if the World it is given is
// the one it held before it was closed: it was being served nothing, so the
// same document is still a change to what it has.
func TestAClosedNodeIsWokenByTheWorldItHeldBefore(t *testing.T) {
	b := newBench(t, gatewayAndTwo()...).hold()
	b.s.feedConnected(true)
	b.run(time.Second)

	b.store.fail("2", errLimited)
	b.s.changed(2, 2)
	b.run(31 * time.Second)
	require.True(t, b.closed(2))
	require.Equal(t, []types.NodeID{2}, b.wakes())

	// The change was undone before the head could read it.
	b.store.fail("2", nil)
	b.run(1100 * time.Millisecond)

	require.False(t, b.closed(2))
	assert.Equal(t, []types.NodeID{2}, b.wakes())
	assert.Len(t, b.full(2, 1).Peers, 1)
}

// The gateway's own node is under the same rule. Its read is refused for 31
// seconds and then lands: this is how long the installation is without it.
func TestAGatewayRefusedForThirtyOneSecondsIsClosedForAboutOne(t *testing.T) {
	b := newBench(t, gatewayAndTwo()...).hold()
	b.s.feedConnected(true)
	b.run(time.Second)

	b.store.fail("1", errLimited)
	b.s.changed(1, 2)

	started := b.tick.now()

	var closedAt, openedAt time.Duration

	for b.tick.now().Sub(started) < 40*time.Second {
		if b.tick.now().Sub(started) >= 31*time.Second {
			b.store.give(at(b.store.worlds["1"], 2))
		}

		b.run(b.s.pace / 2)

		switch {
		case closedAt == 0 && b.closed(1):
			closedAt = b.tick.now().Sub(started)

			assert.Empty(t, b.full(1, 2, 3).Peers, "the gateway is told it has no peers")
		case closedAt != 0 && openedAt == 0 && !b.closed(1):
			openedAt = b.tick.now().Sub(started)
		}
	}

	require.NotZero(t, closedAt)
	require.NotZero(t, openedAt)

	t.Logf("gateway refused for 31s: closed at %s, open again at %s, closed for %s",
		closedAt, openedAt, openedAt-closedAt)

	assert.InDelta(t, 30*time.Second, closedAt, float64(500*time.Millisecond))
	assert.LessOrEqual(t, openedAt-closedAt, 2*time.Second,
		"a closed node is asked about every second, so it is open again within one of the read landing")
	assert.Len(t, b.full(1, 2, 3).Peers, 2)
}

// A planned restart of the registry closes nothing. Three nodes are named in
// the last second before it stops and their reads cannot be made for two
// minutes: each keeps its last World throughout, and all three are read within
// a second of the stream coming back.
func TestARegistryAwayForTwoMinutesClosesNothing(t *testing.T) {
	for name, tt := range map[string]struct {
		failure error
		drops   bool
	}{
		// The connection is refused and the stream ends.
		"the stream ends": {errRegistryDown, true},
		// The registry goes without saying so: reads time out, and the
		// stream's idle watchdog has not yet noticed.
		"the stream hangs": {context.DeadlineExceeded, false},
		// Something in front of it answers 503 once the stream is gone.
		"a proxy answers": {errFault, true},
	} {
		t.Run(name, func(t *testing.T) {
			b := newBench(t, gatewayAndTwo()...).hold()
			b.s.feedConnected(true)
			b.run(time.Second)

			b.store.failEvery(tt.failure)

			for _, nodeID := range []types.NodeID{1, 2, 3} {
				b.s.changed(nodeID, 2)
			}

			if tt.drops {
				b.s.feedConnected(false)
			}

			b.run(2 * time.Minute)

			for _, nodeID := range []types.NodeID{1, 2, 3} {
				assert.False(t, b.closed(nodeID), "node %d", nodeID)
				assert.EqualValues(t, 1, b.revision(nodeID))
			}

			assert.Len(t, b.full(1, 2, 3).Peers, 2)
			assert.Empty(t, b.wakes(), "nobody was told anything")

			// It comes back, with the three changes it made before it went.
			b.store.failEvery(nil)

			for _, key := range []string{"1", "2", "3"} {
				b.store.give(at(b.store.worlds[key], 2))
			}

			b.s.feedConnected(false)
			b.s.feedConnected(true)
			b.run(time.Second)

			for _, nodeID := range []types.NodeID{1, 2, 3} {
				assert.EqualValues(t, 2, b.revision(nodeID), "node %d is read within a second", nodeID)
			}

			assert.ElementsMatch(t, []types.NodeID{1, 2, 3}, b.wakes())
		})
	}
}

// The boundary. The registry comes back and refuses the read at once: the
// grace starts then, from nothing, because none of the two minutes it was away
// counted. And it is paused, not thrown away, by a registry that goes away in
// the middle of refusing.
func TestTheGraceCountsOnlyWhileTheRegistryIsThere(t *testing.T) {
	t.Run("back and refusing at once", func(t *testing.T) {
		b := newBench(t, gatewayAndTwo()...).hold()

		b.store.failEvery(errRegistryDown)
		b.s.changed(2, 2)
		b.run(2 * time.Minute)
		require.False(t, b.closed(2))

		b.store.failEvery(nil)
		b.store.fail("2", errLimited)
		b.s.feedConnected(true)

		b.run(29 * time.Second)
		assert.False(t, b.closed(2), "the grace began when the registry came back")

		b.run(2 * time.Second)
		assert.True(t, b.closed(2))
	})

	t.Run("away in the middle of refusing", func(t *testing.T) {
		b := newBench(t, gatewayAndTwo()...).hold()

		b.store.fail("2", errLimited)
		b.s.changed(2, 2)
		b.run(20 * time.Second)

		b.store.failEvery(errRegistryDown)
		b.run(2 * time.Minute)
		require.False(t, b.closed(2), "two minutes away add nothing to twenty seconds of refusal")

		b.store.failEvery(nil)
		b.run(6 * time.Second)
		assert.False(t, b.closed(2), "the first refusal after it is back starts the clock again")

		b.run(14 * time.Second)
		assert.True(t, b.closed(2), "and the refusal before it went still counts")
	})
}

// The registry dies behind something that goes on answering: every read is a
// 502, and the stream is still open because nothing has closed it. The head
// cannot tell that from a registry that is failing except by the stream, which
// has stopped speaking. One fault is counted, for the line the stream last
// delivered, and no more: nothing closes, while the stream stays open and
// after the watchdog has ended it.
func TestARegistryThatDiedBehindSomethingThatAnswersClosesNothing(t *testing.T) {
	b := newBench(t, gatewayAndTwo()...).hold()
	b.s.feedConnected(true)
	b.speaking(keepalive).run(20 * time.Second)

	// The event is the last thing the stream says.
	b.speaking(0)
	b.s.streamLine()
	b.store.failEvery(errFault)
	b.s.changed(2, 2)

	b.run(45 * time.Second)
	assert.False(t, b.closed(2), "45 seconds of 502s and a silent stream")

	// The watchdog ends the stream, and the reconnect is answered 502 too.
	b.s.feedConnected(false)
	b.run(10 * time.Minute)

	assert.False(t, b.closed(2))
	assert.Len(t, b.full(2, 1).Peers, 1, "served as last seen for as long as it lasts")

	b.s.mu.Lock()
	defer b.s.mu.Unlock()

	assert.LessOrEqual(t, b.s.refusedFor(b.s.entries[2]), worldRefusalGap, "one fault's worth was counted")
}

// The registry is alive, its stream is open and heartbeating, and it answers
// 500 to every read. That is the registry failing, and the node it will not
// give is closed. With nothing on the stream but heartbeats one fault is
// counted for each, so it takes about three times as long as a registry that
// says 429.
//
// How long exactly depends on where in the stream's fifteen seconds the naming
// fell, on whether the stream had said anything the head had not yet counted a
// fault against, and on how the node's own retries then fall against the
// heartbeats: between 80 and 110 seconds after the node was named, whichever
// of those it was.
func TestARegistryThatKeepsItsStreamAndFailsClosesTheNode(t *testing.T) {
	for name, heard := range map[string]bool{
		"the stream had spoken before the naming":       true,
		"the stream had said nothing before the naming": false,
	} {
		t.Run(name, func(t *testing.T) {
			soonest, latest := time.Hour, time.Duration(0)

			// phase is where in the stream's fifteen seconds the naming
			// falls.
			for phase := time.Duration(0); phase < keepalive; phase += 250 * time.Millisecond {
				b := newBench(t, gatewayAndTwo()...).hold()
				b.s.feedConnected(true)
				b.speaking(keepalive)

				if heard {
					b.run(keepalive)
				}

				b.run(phase)

				b.store.failEvery(errFault)
				b.s.changed(2, 2)

				closedAfter := time.Duration(0)
				for ; !b.closed(2) && closedAfter < 5*time.Minute; closedAfter += time.Second {
					b.run(time.Second)
				}

				soonest, latest = min(soonest, closedAfter), max(latest, closedAfter)

				assert.GreaterOrEqual(t, closedAfter, 80*time.Second, "named %s into the stream's fifteen seconds", phase)
				assert.LessOrEqual(t, closedAfter, 110*time.Second, "named %s into the stream's fifteen seconds", phase)
			}

			t.Logf("a node the registry answers 500 about, with only heartbeats on the stream, "+
				"is closed between %s and %s after it was named", soonest, latest)
		})
	}
}

// A stream that has only connected has said nothing yet. A fault counts once
// a line has arrived on it, and not before.
func TestAStreamThatHasOnlyConnectedHasSaidNothing(t *testing.T) {
	b := newBench(t, gatewayAndTwo()...).hold()

	refusing := func() bool {
		b.s.mu.Lock()
		defer b.s.mu.Unlock()

		return b.s.refusing
	}

	b.store.fail("2", errFault)
	b.s.feedConnected(true)
	b.s.changed(2, 2)
	b.run(time.Second)

	require.GreaterOrEqual(t, b.store.callsFor("2"), 2)
	assert.False(t, refusing(), "nothing has been said on the stream")

	b.s.streamLine()
	b.run(time.Second)

	assert.True(t, refusing(), "the first fault after a line is counted")

	b.s.mu.Lock()
	defer b.s.mu.Unlock()

	assert.False(t, b.s.line, "and the one line is spent")
}

// A status that is not an answer about the node never counts while the stream
// is down, and a read nothing answered never counts at all.
func TestAFaultWithTheStreamDownAndATimeoutNeverClose(t *testing.T) {
	for name, tt := range map[string]struct {
		failure error
		feed    bool
	}{
		"503 with the stream down":   {errFault, false},
		"timeout with the stream up": {context.DeadlineExceeded, true},
		"refused connection":         {errRegistryDown, true},
	} {
		t.Run(name, func(t *testing.T) {
			b := newBench(t, gatewayAndTwo()...).hold()
			b.s.feedConnected(true)
			b.speaking(worldReadPace / 2).run(time.Second)
			b.s.feedConnected(tt.feed)

			if !tt.feed {
				b.speaking(0)
			}

			b.store.fail("2", tt.failure)
			b.s.changed(2, 2)
			b.run(time.Hour)

			assert.False(t, b.closed(2))
			assert.Len(t, b.full(2, 1).Peers, 1, "served as last seen for as long as it lasts")
		})
	}
}

// With the grace set to zero a node is never closed.
func TestAZeroGraceNeverCloses(t *testing.T) {
	b := newBench(t, gatewayAndTwo()...).hold()
	b.s.grace = 0

	b.store.fail("2", errLimited)
	b.s.changed(2, 2)
	b.run(10 * time.Minute)

	assert.False(t, b.closed(2))
}

// Only a node the stream has NAMED is closed. A node that is merely unverified
// — off the disk, or swept — is not known to have changed, and is served as
// last seen however long it is refused.
func TestAnUnverifiedNodeIsNotClosed(t *testing.T) {
	b := newBench(t, gatewayAndTwo()...)
	b.store.failEvery(errLimited)
	b.s.load(map[types.NodeID]*registry.World{2: b.store.worlds["2"]}, WorldMarks{})

	b.run(10 * time.Minute)

	assert.False(t, b.closed(2))
	assert.Equal(t, []string{reachedAddr + "/128"}, prefixes(t, b.full(2).Node))
}

// # A definite answer

// The registry saying there is no World here is acted on at once, with no
// grace: nothing about it is in doubt.
func TestADefiniteAnswerIsServedAtOnce(t *testing.T) {
	for name, tt := range map[string]struct {
		answer   error
		withheld bool
	}{
		"unknown node":     {registry.ErrUnknownNode, false},
		"nothing rendered": {registry.ErrNotRendered, false},
		"removed":          {registry.ErrRemoved, true},
	} {
		t.Run(name, func(t *testing.T) {
			b := newBench(t, gatewayAndTwo()...).hold()

			b.store.fail("2", tt.answer)
			b.s.changed(2, 2)

			assert.Equal(t, []types.NodeID{2, 1}, b.wakes(), "the node, and the node that could see it")

			// Its peers stop being told about it, and are told so.
			seen := b.full(1, 2, 3)
			assert.Equal(t, []int64{3}, peerIDs(seen.Peers))
			assert.Equal(t, []tailcfg.NodeID{2}, seen.PeersRemoved)

			resp := &tailcfg.MapResponse{
				Node:          worldNode(2, "100.64.0.2"),
				Peers:         []*tailcfg.Node{worldNode(1, "100.64.0.1")},
				PacketFilters: map[string][]tailcfg.FilterRule{"base": {{SrcIPs: []string{"*"}}}},
			}
			err := b.m.rewriteFromRegistry(2, resp)

			if tt.withheld {
				require.ErrorIs(t, err, tt.answer)
				assert.Equal(t, []types.NodeID{2}, b.gone, "and the head is told to delete it")

				return
			}

			require.NoError(t, err)
			assert.Empty(t, resp.Peers, "the node itself is served nothing")
			assert.Equal(t, []tailcfg.NodeID{1}, resp.PeersRemoved)
			assert.Equal(t, map[string][]tailcfg.FilterRule{"base": {}}, resp.PacketFilters)
			assert.Equal(t, []string{reachedAddr + "/128"}, prefixes(t, resp.Node))
			assert.Empty(t, b.gone)

			// It was served a World before and is served nothing now,
			// so it is asked about again: after five seconds, then
			// ten, then twenty.
			b.run(34 * time.Second)
			assert.Equal(t, 3, b.store.callsFor("2"), "asked again at 5 and at 15 seconds")

			b.run(2 * time.Second)
			assert.Equal(t, 4, b.store.callsFor("2"), "and at 35")
			assert.Empty(t, b.wakes(), "the same answer wakes nobody")

			// A World rendered for it later arrives as an event.
			b.wakes()
			b.store.give(at(b.store.worlds["2"], 3))
			b.s.changed(2, 3)

			assert.Equal(t, []types.NodeID{2, 1}, b.wakes())
			assert.Len(t, b.full(2, 1).Peers, 1)
			assert.Len(t, b.full(1, 2, 3).Peers, 2)
		})
	}
}

// A node the registry has rendered nothing for yet is refused its map, and its
// device asks again every few seconds. Each of those asks may read the node
// again, five seconds apart at the closest, so the World is served as soon as
// there is one whether or not the stream names the node. Nodes that would see
// it do not cause a read of it, and a removed node is not asked about again.
func TestANodeWithNoWorldYetIsAskedAboutAgainWhenItsMapIs(t *testing.T) {
	own := func(b *bench) error {
		resp := &tailcfg.MapResponse{
			Node:          worldNode(2, "100.64.0.2"),
			PacketFilters: map[string][]tailcfg.FilterRule{"base": {{SrcIPs: []string{"*"}}}},
		}

		return b.m.rewriteFromRegistry(2, resp)
	}

	t.Run("nothing rendered", func(t *testing.T) {
		b := newBench(t, gatewayAndTwo()...)
		rendered := b.store.worlds["2"]

		b.store.fail("2", registry.ErrNotRendered)

		require.ErrorIs(t, own(b), registry.ErrNotRendered)
		require.ErrorIs(t, own(b), registry.ErrNotRendered)
		assert.Equal(t, 1, b.store.callsFor("2"), "asked again at once, it is not read again")

		b.tick.advance(4 * time.Second)
		b.full(1, 2, 3)
		require.ErrorIs(t, own(b), registry.ErrNotRendered)
		assert.Equal(t, 1, b.store.callsFor("2"))

		b.tick.advance(time.Second)
		b.full(1, 2, 3)
		assert.Equal(t, 1, b.store.callsFor("2"), "a node that would see it does not have it read")

		require.ErrorIs(t, own(b), registry.ErrNotRendered)
		assert.Equal(t, 2, b.store.callsFor("2"), "five seconds on, its own map does")

		// Asked a second time and answered the same, the wait doubles.
		b.tick.advance(9 * time.Second)
		require.ErrorIs(t, own(b), registry.ErrNotRendered)
		assert.Equal(t, 2, b.store.callsFor("2"), "nine seconds on it is not asked a third time")

		// It is rendered, and no event says so.
		b.wakes()
		b.store.give(rendered)
		b.tick.advance(time.Second)

		require.NoError(t, own(b))
		assert.Equal(t, 3, b.store.callsFor("2"))
		assert.Equal(t, []types.NodeID{2, 1}, b.wakes(), "the node, and the node that can now see it")
	})

	t.Run("removed", func(t *testing.T) {
		b := newBench(t, gatewayAndTwo()...)

		b.store.fail("2", registry.ErrRemoved)

		require.ErrorIs(t, own(b), registry.ErrRemoved)
		b.tick.advance(time.Minute)
		require.ErrorIs(t, own(b), registry.ErrRemoved)
		assert.Equal(t, 1, b.store.callsFor("2"))
	})
}

// The same question asked of the wire: what the head serves a changed node,
// and the node that can see it, for each thing the registry can answer about
// its World. The registry here is an HTTP server and the reader is the real
// client, so the table is the statuses and bodies themselves.
//
// "none" is a definite answer and is served at once. "kept" is the last World,
// which is what a refusal or a fault leaves a node with until the grace is up;
// a registry that keeps answering that way for 31 seconds closes the node. The
// stream here says something between one read and the next, so that a fault
// is known to be the registry's.
func TestWhatTheHeadServesForEachAnswerOfTheRegistry(t *testing.T) {
	const (
		kept     = "its last World"
		shut     = "nothing"
		withheld = "no map"
	)

	for _, tt := range []struct {
		name    string
		status  int
		body    string
		atOnce  string
		after31 string
		dropped bool // the node that could see it stops being told about it
	}{
		{"404 removed", 404, `{"error":"removed"}`, withheld, withheld, true},
		{"404 unknown_node", 404, `{"error":"unknown_node"}`, shut, shut, true},
		{"409 not_rendered", 409, `{"error":"not_rendered"}`, shut, shut, true},
		{"200 unsupported renderer", 200, `{"renderer_version":99,"revision":2,"head_node_id":"2"}`, withheld, withheld, true},
		{"404 from something else", 404, `<html>Not found</html>`, kept, shut, false},
		{"410", 410, `{"error":"gone"}`, kept, shut, false},
		{"429", 429, `{"error":"rate_limited"}`, kept, shut, false},
		{"500", 500, ``, kept, shut, false},
		{"503", 503, ``, kept, shut, false},
		{"401", 401, `{"error":"unauthorized"}`, kept, shut, false},
		{"200 that is not a World", 200, `<html>ok</html>`, kept, shut, false},
		{"200 that is an empty document", 200, `{}`, kept, shut, false},
		{"200 that is null", 200, `null`, kept, shut, false},
		{"200 that is a document of another kind", 200, `{"error":"unknown_node"}`, kept, shut, false},
		{"200 with another node's World", 200, `{"renderer_version":1,"revision":2,"head_node_id":"1"}`, kept, shut, false},
		{"200 larger than a document may be", 200, `{"pad":"` + strings.Repeat("a", 9<<20) + `"}`, kept, shut, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			b := newBench(t, gatewayAndTwo()...).hold()

			var answer atomic.Bool

			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				id := path.Base(r.URL.Path)

				if id == "2" && answer.Load() {
					w.WriteHeader(tt.status)
					fmt.Fprint(w, tt.body)

					return
				}

				assert.NoError(t, json.NewEncoder(w).Encode(b.store.worlds[id]))
			}))
			t.Cleanup(server.Close)

			b.s.source = registry.New(server.URL, "bearer")
			b.s.feedConnected(true)
			b.speaking(worldReadPace / 2).run(time.Second)

			answer.Store(true)
			b.s.changed(2, 2)
			b.s.reads.Wait()

			serves := func() string {
				resp := &tailcfg.MapResponse{
					Node:          worldNode(2, "100.64.0.2"),
					Peers:         []*tailcfg.Node{worldNode(1, "100.64.0.1")},
					PacketFilters: map[string][]tailcfg.FilterRule{"base": {{SrcIPs: []string{"*"}}}},
				}

				err := b.m.rewriteFromRegistry(2, resp)

				switch {
				case err != nil:
					return withheld
				case len(resp.Peers) == 0:
					return shut
				default:
					return kept
				}
			}

			sees := func() bool {
				return len(b.full(1, 2, 3).Peers) == 2
			}

			assert.Equal(t, tt.atOnce, serves(), "at once")
			assert.Equal(t, !tt.dropped, sees(), "the gateway is told about it, at once")

			b.run(31 * time.Second)

			assert.Equal(t, tt.after31, serves(), "after 31 seconds of the same answer")
			assert.Equal(t, !tt.dropped, sees(), "the gateway is told about it, after 31 seconds")

			for _, other := range []types.NodeID{1, 3} {
				assert.False(t, b.closed(other), "no other node is closed")
			}

			removed := tt.status == 404 && tt.atOnce == withheld
			assert.Equal(t, removed, len(b.gone) > 0, "the head is told to delete only a removed node")
		})
	}
}

// An answer that lands for a node the head forgot while it was being read is
// discarded, even if the node has been asked about again since: it is an answer
// to a question the head no longer has.
func TestAnAnswerAboutAForgottenNodeIsDiscarded(t *testing.T) {
	b := newBench(t, gatewayAndTwo()...).hold()

	b.store.gate("2")
	b.store.give(at(b.store.worlds["2"], 2))
	b.s.changed(2, 2)
	require.Eventually(t, func() bool { return b.store.callsFor("2") == 1 }, time.Second, time.Millisecond)

	// The head deletes the node, and a map built for a node that could
	// see it asks about it once more. That read is told it is removed.
	b.s.forget(2)
	b.store.fail("2", registry.ErrRemoved)
	b.s.view(2, 0)
	require.Eventually(t, func() bool { return b.store.callsFor("2") == 2 }, time.Second, time.Millisecond)

	b.store.release("2")

	assert.Empty(t, b.wakes(), "nobody is woken for the World the first read carried")

	held := b.s.view(2, 0)
	assert.Nil(t, held.world)
	require.ErrorIs(t, held.none, registry.ErrRemoved)
}

// # A sweep and a restart

// A sweep reads nothing itself. A map build waits for the read of a node it
// needs, once; every other node is read once, under the pace; and the sweep is
// settled when the registry has answered about all of them.
func TestASweepReadsEveryNodeOnceUnderThePace(t *testing.T) {
	const nodes = 40

	b := newBench(t)

	ids := make([]types.NodeID, 0, nodes)

	for id := range nodes {
		key := registry.NodeID(uint64(id + 1))
		b.store.worlds[key] = world(key, "acme", "n", []string{selfAddr})

		ids = append(ids, types.NodeID(id+1))
	}

	b.hold()

	// One node is registered and has no World held: the sweep covers it.
	ids = append(ids, types.NodeID(nodes+1))

	b.s.sweep(ids)
	assert.Zero(t, b.store.totalCalls(), "the sweep itself asks nothing")
	assert.False(t, b.s.sweepSettled())

	b.full(7)
	b.full(7)
	assert.Equal(t, 1, b.store.callsFor("7"), "a build waits for its node's read, once")
	assert.Equal(t, 1, b.store.totalCalls())

	b.run(time.Second)
	assert.LessOrEqual(t, b.store.totalCalls(), 1+8+1, "eight a second")

	b.run(5 * time.Second)

	for id := range nodes + 1 {
		assert.Equal(t, 1, b.store.callsFor(registry.NodeID(uint64(id+1))), "node %d", id+1)
	}

	assert.True(t, b.s.sweepSettled())
	assert.Empty(t, b.wakes(), "nothing had changed, so nobody is woken")
}

// A node the stream has named is read ahead of the sweep: the sweep is every
// node the head cannot say has moved, and the named one is a node it knows
// has.
func TestANamedNodeIsReadAheadOfTheSweep(t *testing.T) {
	const nodes = 40

	b := newBench(t)

	ids := make([]types.NodeID, 0, nodes)

	for id := range nodes {
		key := registry.NodeID(uint64(id + 1))
		b.store.worlds[key] = world(key, "acme", "n", []string{selfAddr})

		ids = append(ids, types.NodeID(id+1))
	}

	b.hold()

	// The last node the sweep would come to is named, and its first read
	// fails; then the head loses its place in the stream.
	b.store.fail("40", errRegistryDown)
	b.s.changed(40, 2)
	b.s.reads.Wait()
	b.store.give(at(b.store.worlds["40"], 2))
	b.s.sweep(ids)

	b.run(500 * time.Millisecond)

	assert.EqualValues(t, 2, b.revision(40), "its retry at 250ms went ahead of the sweep")
	assert.False(t, b.s.sweepSettled(), "which has most of its nodes still to read")

	b.run(6 * time.Second)
	assert.True(t, b.s.sweepSettled())
}

// A sweep that arrives while a read is out is not covered by that read's
// answer: it began before the head lost its place.
func TestASweepDuringAReadIsReadAgain(t *testing.T) {
	b := newBench(t, gatewayAndTwo()...).hold()

	b.store.gate("2")

	b.s.changed(2, 2)
	require.Eventually(t, func() bool { return b.store.callsFor("2") == 1 }, time.Second, time.Millisecond)

	b.s.sweep(nil)

	b.store.release("2")
	b.s.reads.Wait()

	assert.Equal(t, 2, b.store.callsFor("2"))
}

// The ready gate. A World off the disk is read before it is served, by the
// build that needs it. If the registry cannot be asked, the build is served
// the document off the disk — fail-static — and does not ask again; the paced
// reader does.
func TestAWorldOffTheDiskIsReadBeforeItIsServed(t *testing.T) {
	old := world("2", "acme", "old-name", []string{reachedAddr})
	current := at(old, 2, func(w *registry.World) {
		w.Names = []registry.Name{{Org: "acme", Label: "two"}}
	})

	t.Run("the registry answers", func(t *testing.T) {
		b := newBench(t, current)
		b.s.load(map[types.NodeID]*registry.World{2: old}, WorldMarks{})

		assert.Equal(t, "two.acme."+baseDomain+".", b.full(2).Node.Name)
		assert.Equal(t, 1, b.store.callsFor("2"))
	})

	t.Run("the registry is away", func(t *testing.T) {
		b := newBench(t, current)
		b.store.failEvery(errRegistryDown)
		b.s.load(map[types.NodeID]*registry.World{2: old}, WorldMarks{})

		for range 3 {
			assert.Equal(t, "old-name.acme."+baseDomain+".", b.full(2).Node.Name)
		}

		assert.Equal(t, 1, b.store.callsFor("2"), "three builds, one read")

		// It comes back: the paced reader finds out, and wakes the node.
		b.store.failEvery(nil)
		b.run(6 * time.Second)

		assert.Equal(t, []types.NodeID{2}, b.wakes())
		assert.Equal(t, "two.acme."+baseDomain+".", b.full(2).Node.Name)
	})

	t.Run("no world on the disk and the registry away", func(t *testing.T) {
		b := newBench(t, current)
		b.store.failEvery(errRegistryDown)

		for range 3 {
			err := b.m.rewriteFromRegistry(2, &tailcfg.MapResponse{Node: worldNode(2, "100.64.0.2")})
			require.ErrorIs(t, err, errRegistryDown)
		}

		assert.Equal(t, 1, b.store.callsFor("2"), "a node with nothing to serve is not a reason to ask per build")

		b.store.failEvery(nil)
		b.run(6 * time.Second)
		assert.Equal(t, "two.acme."+baseDomain+".", b.full(2).Node.Name)
	})
}

// A head restarted while a node is changed and unread comes back knowing it:
// the node is named again, so the grace applies to it. Without that the
// restart would turn a node known to be stale into one merely last seen.
func TestAChangedAndUnreadNodeIsStillNamedAfterARestart(t *testing.T) {
	b := newBench(t, gatewayAndTwo()...).hold()

	b.store.fail("2", errLimited)
	b.s.changed(2, 7)
	b.s.reads.Wait()

	worlds, marks := b.s.snapshot()
	require.Equal(t, map[types.NodeID]int64{2: 7}, marks.Changed)
	require.Len(t, worlds, 3, "the last World of the changed node is still written down")

	restarted := newBench(t, gatewayAndTwo()...)
	restarted.store.fail("2", errLimited)
	restarted.s.load(worlds, marks)

	restarted.run(29 * time.Second)
	assert.False(t, restarted.closed(2))
	assert.Len(t, restarted.full(2, 1).Peers, 1, "served as last seen inside the grace")

	restarted.run(2 * time.Second)
	assert.True(t, restarted.closed(2), "and closed past it, as it would have been without the restart")

	restarted.store.give(at(restarted.store.worlds["2"], 7))
	restarted.run(2 * time.Second)
	assert.False(t, restarted.closed(2))

	_, marks = restarted.s.snapshot()
	assert.Empty(t, marks.Changed)
}

// A World the registry has said is not there is not written to the disk: off
// the disk it would be served as last seen by a head that could not ask.
func TestAWorldTheRegistrySaysIsNotThereIsNotPersisted(t *testing.T) {
	b := newBench(t, gatewayAndTwo()...).hold()

	b.store.fail("2", registry.ErrUnknownNode)
	b.s.changed(2, 2)
	b.s.reads.Wait()

	worlds, marks := b.s.snapshot()
	assert.NotContains(t, worlds, types.NodeID(2))
	assert.Empty(t, marks.Changed)
}

// # With the stream down, and the audit

// With the stream down a held World is asked about again once it is a minute
// old, under the pace, and a difference is served and wakes the node. With the
// registry away too, the head goes on serving what it last held for as long as
// that lasts: an hour, here.
func TestWithTheStreamDownEveryWorldIsReadAgainAfterAMinute(t *testing.T) {
	b := newBench(t, gatewayAndTwo()...).hold()

	b.run(59 * time.Second)
	assert.Zero(t, b.store.totalCalls())

	b.store.give(at(b.store.worlds["2"], 2, func(w *registry.World) { w.Filters = nil }))
	b.run(2 * time.Second)

	assert.Equal(t, 3, b.store.totalCalls(), "each of the three, once")
	assert.Equal(t, []types.NodeID{2}, b.wakes())
	assert.Empty(t, b.full(2, 1).Peers, "the withdrawal is served")

	b.store.failEvery(errRegistryDown)
	b.run(time.Hour)

	assert.Len(t, b.full(1, 2, 3).Peers, 2, "an hour cut off: the netmaps last rendered")
	assert.False(t, b.closed(1))
	assert.InDelta(t, 3+3*60, b.store.totalCalls(), 6, "asked once a minute each, and no more")
}

// With the stream up nothing is read on a timer but the audit: once an hour,
// each World, under the pace. A difference it finds is put right at once, and
// if the stream has not named it half a minute later it is a missed event,
// counted and said out loud.
func TestTheAuditFindsAChangeTheStreamNeverNamed(t *testing.T) {
	b := newBench(t, gatewayAndTwo()...).hold()
	b.s.feedConnected(true)
	b.run(59 * time.Minute)
	assert.Zero(t, b.store.totalCalls(), "nothing is asked for an hour")

	missed := testutil.ToFloat64(registryMissedEvents)
	logs := captureLogs(t)

	b.store.give(at(b.store.worlds["2"], 2, func(w *registry.World) { w.Filters = nil }))
	b.run(3 * time.Minute)

	assert.Equal(t, 3, b.store.totalCalls(), "each of the three, once")
	assert.Equal(t, []types.NodeID{2}, b.wakes())
	assert.Empty(t, b.full(2, 1).Peers)

	assert.InDelta(t, missed+1, testutil.ToFloat64(registryMissedEvents), 0)
	assert.Contains(t, logs.String(), "the change stream never named")
}

// An event that is only a moment behind the document is not a missed one.
func TestAnAuditTheStreamCatchesUpWithIsNotAMissedEvent(t *testing.T) {
	b := newBench(t, gatewayAndTwo()...).hold()
	b.s.feedConnected(true)
	b.run(59 * time.Minute)

	missed := testutil.ToFloat64(registryMissedEvents)

	b.store.give(at(b.store.worlds["2"], 2))
	b.run(70 * time.Second)
	require.EqualValues(t, 2, b.revision(2), "the audit read it first")

	calls := b.store.totalCalls()

	b.s.changed(2, 2)
	b.run(time.Minute)

	assert.InDelta(t, missed, testutil.ToFloat64(registryMissedEvents), 0)
	assert.Equal(t, calls, b.store.totalCalls(), "and the late event reads nothing")
}

// # The batcher's seam

// The batcher is the seam the change-stream runner drives, so the same
// operations have to be reachable through it.
func TestBatcherExposesTheWorldStore(t *testing.T) {
	store := newFakeWorlds(map[string]*registry.World{
		"1": world("1", "acme", "n1", []string{selfAddr}),
	})
	b := &Batcher{mapper: newTestMapper(store)}

	b.LoadWorlds(map[types.NodeID]*registry.World{1: store.worlds["1"]}, WorldMarks{Changed: map[types.NodeID]int64{1: 4}})

	worlds, marks := b.SnapshotWorlds()
	require.Len(t, worlds, 1)
	require.Equal(t, map[types.NodeID]int64{1: 4}, marks.Changed)

	b.SweepWorlds([]types.NodeID{1})
	assert.False(t, b.SweepSettled())

	store.give(at(store.worlds["1"], 4))
	b.WorldChanged(1, 4)
	b.mapper.worlds.reads.Wait()

	assert.True(t, b.SweepSettled())
	assert.Equal(t, 1, store.callsFor("1"))

	b.FeedConnected(true)
	b.ForgetWorld(1)

	worlds, marks = b.SnapshotWorlds()
	assert.Empty(t, worlds)
	assert.Empty(t, marks.Changed)
}

// A head with no registry has no store, and every one of these is a no-op
// rather than a panic: app.go must be able to call them without asking.
func TestTheWorldStoreIsInertWithoutARegistry(t *testing.T) {
	b := &Batcher{mapper: &mapper{}}

	assert.NotPanics(t, func() {
		b.LoadWorlds(map[types.NodeID]*registry.World{1: {}}, WorldMarks{})
		b.SweepWorlds([]types.NodeID{1})
		b.WorldChanged(1, 1)
		b.ForgetWorld(1)
		b.SeedWorld(1, &registry.World{})
		b.FeedConnected(true)
		b.OnWorldRemoved(func(types.NodeID) {})
	})

	assert.True(t, b.SweepSettled())

	worlds, marks := b.SnapshotWorlds()
	assert.Nil(t, worlds)
	assert.Empty(t, marks.Changed)
}

// The reader is a pool of eight, never a connection per node.
func TestTheReaderReadsEightAtATime(t *testing.T) {
	const nodes = 32

	b := newBench(t)

	for id := range nodes {
		key := registry.NodeID(uint64(id + 1))
		b.store.worlds[key] = world(key, "acme", "n", []string{selfAddr})
		b.store.slow[key] = 20 * time.Millisecond
	}

	for id := range nodes {
		b.s.changed(types.NodeID(id+1), 1)
	}

	b.s.reads.Wait()

	assert.Equal(t, worldReaders, b.store.peakInFlight())
	assert.Equal(t, nodes, b.store.totalCalls())
}

// # A read answered with the stream down
//
// With the stream down, a read the registry answers, with a World or with its
// own word that there is none, is signalled, once however many are answered, so
// that whoever follows the stream can ask for it again. A refusal is not that,
// a read nothing answered is not that, and with the stream up nothing is
// signalled at all.
func TestAReadAnsweredWithTheStreamDownIsSignalled(t *testing.T) {
	signalled := func(b *bench) bool {
		select {
		case <-b.s.answered:
			return true
		default:
			return false
		}
	}

	read := func(b *bench, id uint64, revision int64) {
		b.s.changed(types.NodeID(id), revision)
		b.s.reads.Wait()
	}

	t.Run("a World", func(t *testing.T) {
		b := newBench(t, gatewayAndTwo()...).hold()

		read(b, 2, 2)
		read(b, 3, 2)

		assert.True(t, signalled(b))
		assert.False(t, signalled(b), "two answers are one signal")
	})

	t.Run("the registry's word that there is no World", func(t *testing.T) {
		b := newBench(t, gatewayAndTwo()...).hold()

		b.store.fail("2", registry.ErrNotRendered)
		read(b, 2, 2)

		assert.True(t, signalled(b))
	})

	t.Run("not a refusal, and not a read nothing answered", func(t *testing.T) {
		for _, err := range []error{registry.ErrRateLimited, errRegistryDown, &registry.StatusError{Status: 503}} {
			b := newBench(t, gatewayAndTwo()...).hold()

			b.store.fail("2", err)
			read(b, 2, 2)

			assert.False(t, signalled(b), "%v", err)
		}
	})

	t.Run("not with the stream up", func(t *testing.T) {
		b := newBench(t, gatewayAndTwo()...).hold()
		b.s.feedConnected(true)

		read(b, 2, 2)

		assert.False(t, signalled(b))
	})
}
