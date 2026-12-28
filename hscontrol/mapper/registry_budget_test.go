package mapper

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/juanfont/headscale/hscontrol/registry"
	"github.com/juanfont/headscale/hscontrol/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"tailscale.com/tailcfg"
)

// errTooLarge is why a body was not read, for a test that needs one.
var errTooLarge = errors.New("larger than a document may be")

// limited is a registry that allows one head 600 answers held and ten more a
// second, on the bench's clock. short is how far short of ten a second it
// falls: a registry that gives the head less than the head was told.
type limited struct {
	inner *fakeWorlds
	now   func() time.Time
	short float64

	mu      sync.Mutex
	held    float64
	last    time.Time
	asked   int
	refused int
}

func (l *limited) World(ctx context.Context, id string) (*registry.World, error) {
	l.mu.Lock()

	now := l.now()
	if !l.last.IsZero() {
		l.held = min(600, max(0, l.held+now.Sub(l.last).Seconds()*(10-l.short)))
	}

	l.last = now
	l.asked++

	if l.held < 1 {
		l.refused++
		l.mu.Unlock()

		return nil, registry.ErrRateLimited
	}

	l.held--
	l.mu.Unlock()

	return l.inner.World(ctx, id)
}

// unanswered names a node whose read is in progress and never comes back: the
// store holds a read of it that nothing will finish.
//
//nolint:unparam // the node is the caller's to name
func (b *bench) unanswered(nodeID types.NodeID, revision int64) {
	b.s.mu.Lock()
	b.s.entries[nodeID].flight = &worldFlight{done: make(chan struct{})}
	b.s.mu.Unlock()

	b.s.changed(nodeID, revision)
}

// crowd is a bench holding the Worlds of nodes 1 to n, each at revision 1.
func crowd(t *testing.T, n int) *bench {
	t.Helper()

	b := newBench(t)

	for id := 1; id <= n; id++ {
		key := registry.NodeID(uint64(id))
		b.store.worlds[key] = world(key, "acme", "n", []string{selfAddr})
	}

	return b
}

// resync runs a bench for d while `busy` nodes a second, of those numbered
// above `named`, change and are named. It answers how long it took for every
// node up to `named` to be read, and how many nodes were closed at any time.
func resync(b *bench, named, others, busy int, d time.Duration) (time.Duration, int) {
	b.t.Helper()

	var (
		step     = b.s.pace / 2
		current  = time.Duration(-1)
		closed   = map[types.NodeID]bool{}
		revision = map[int]int64{}
		next     int
	)

	for elapsed := time.Duration(0); elapsed < d; elapsed += step {
		if busy > 0 && elapsed%time.Second == 0 {
			for range busy {
				id := named + 1 + next%others
				next++
				revision[id]++

				key := registry.NodeID(uint64(id)) //nolint:gosec // test node ids are small
				b.store.give(at(b.store.worlds[key], revision[id]+1))
				b.s.changed(types.NodeID(id), revision[id]+1) //nolint:gosec // test node ids are small
			}
		}

		b.s.reads.Wait()
		b.s.pump()
		b.s.reads.Wait()

		unread := 0

		b.s.mu.Lock()
		for id, e := range b.s.entries {
			if e.closed {
				closed[id] = true
			}

			if int(id) <= named && e.named { //nolint:gosec // test node ids are small
				unread++
			}
		}
		b.s.mu.Unlock()

		if unread == 0 && current < 0 {
			current = elapsed
		}

		b.tick.advance(step)
	}

	return current, len(closed)
}

// # One budget for every read
//
// Every node changes and is named at one instant, and five other nodes a
// second go on changing. The head reads as many at once as its budget holds
// and the rest in their turn, so it never asks more than the registry answers:
// no read is refused, and so no node is closed. The same holds when the
// registry gives a hundred answers a minute fewer than that.
func TestAMassNamingIsNotRefusedByTheRegistrysOwnLimit(t *testing.T) {
	for _, tt := range []struct {
		nodes int
		short float64 // of ten a second, a minute
		by    time.Duration
	}{
		{1000, 0, 66 * time.Second},
		{3000, 0, 316 * time.Second},
		{1000, 100, 66 * time.Second},
		{3000, 100, 316 * time.Second},
	} {
		t.Run(fmt.Sprintf("%d nodes, the registry %v a minute short", tt.nodes, tt.short), func(t *testing.T) {
			b := crowd(t, tt.nodes+600).hold()

			limit := &limited{inner: b.store, now: b.tick.now, held: 600, short: tt.short / 60}
			b.s.source = limit
			b.s.feedConnected(true)
			b.run(time.Second)

			for id := 1; id <= tt.nodes; id++ {
				b.store.give(at(b.store.worlds[registry.NodeID(uint64(id))], 2))
			}

			for id := 1; id <= tt.nodes; id++ {
				b.s.changed(types.NodeID(id), 2) //nolint:gosec // test node ids are small
			}

			b.s.reads.Wait()
			assert.Equal(t, types.DefaultRegistryReadBurst, limit.asked, "what the budget held")

			current, closed := resync(b, tt.nodes, 600, 5, tt.by+2*time.Minute)

			t.Logf("%d nodes named at once, 5 others a second, the registry %v a minute short: "+
				"every one of them read after %s, %d reads, %d refused, %d closed",
				tt.nodes, tt.short, current, limit.asked, limit.refused, closed)

			assert.Zero(t, limit.refused, "the head asked no more than it is answered")
			assert.Zero(t, closed)
			assert.Positive(t, current)
			assert.LessOrEqual(t, current, tt.by, "the budget, and then eight a second")
		})
	}
}

// A head restarted with three thousand nodes named and unread in its file,
// while five other nodes a second go on changing: the named are read first,
// eight a second, and nothing is refused.
func TestARestartWithThreeThousandNamedIsNotRefused(t *testing.T) {
	const nodes = 3000

	b := crowd(t, nodes+600)

	disk := map[types.NodeID]*registry.World{}
	marks := WorldMarks{Changed: map[types.NodeID]int64{}}

	for id := 1; id <= nodes+600; id++ {
		key := registry.NodeID(uint64(id))
		disk[types.NodeID(id)] = b.store.worlds[key] //nolint:gosec // test node ids are small

		if id <= nodes {
			b.store.give(at(b.store.worlds[key], 2))

			marks.Changed[types.NodeID(id)] = 2 //nolint:gosec // test node ids are small
		}
	}

	limit := &limited{inner: b.store, now: b.tick.now, held: 600}
	b.s.source = limit
	b.s.load(disk, marks)
	b.s.feedConnected(true)

	current, closed := resync(b, nodes, 600, 5, 8*time.Minute)

	t.Logf("restarted with %d named: every one of them read after %s, %d reads, %d refused, %d closed",
		nodes, current, limit.asked, limit.refused, closed)

	assert.Zero(t, limit.refused)
	assert.Zero(t, closed)
	assert.Positive(t, current)
	assert.LessOrEqual(t, current, time.Duration(nodes)*worldReadPace+2*time.Second)
}

// A first read the budget has nothing for is made in its turn, the node that
// was named first being read first; and a node named again while it waits
// keeps its place.
func TestAFirstReadPastTheBudgetWaitsItsTurn(t *testing.T) {
	b := crowd(t, 6).hold()
	b.s.budget(2, 8)

	for id := 1; id <= 6; id++ {
		b.store.give(at(b.store.worlds[registry.NodeID(uint64(id))], 2))
		b.s.changed(types.NodeID(id), 2) //nolint:gosec // test node ids are small
		b.tick.advance(time.Millisecond)
	}

	b.s.reads.Wait()
	assert.Equal(t, 2, b.store.totalCalls(), "the budget held two")
	assert.Equal(t, int64(2), b.revision(1))
	assert.Equal(t, int64(2), b.revision(2))

	// Node 6 changes again, and node 3 too: neither moves in the queue.
	b.store.give(at(b.store.worlds["6"], 3))
	b.s.changed(6, 3)
	b.store.give(at(b.store.worlds["3"], 3))
	b.s.changed(3, 3)

	var order []int64

	read := map[int64]bool{}

	// The budget earns a read each pace, and the first is a pace away.
	for range 5 {
		b.run(worldReadPace)

		for id := int64(3); id <= 6; id++ {
			if !read[id] && b.store.callsFor(registry.NodeID(uint64(id))) > 0 { //nolint:gosec // test node ids are small
				read[id] = true
				order = append(order, id)
			}
		}
	}

	assert.Equal(t, []int64{3, 4, 5, 6}, order, "in the order they were first named")
	assert.Equal(t, 6, b.store.totalCalls(), "one read each")
	assert.Equal(t, int64(3), b.revision(3))
	assert.Equal(t, int64(3), b.revision(6))
}

// # Whose refusal counts
//
// The registry refuses every read the head makes. A node named meanwhile is
// closed once it has been named for thirty seconds of that, though its own
// read never came back refused: here it never comes back at all.
func TestARegistryRefusingEveryReadClosesANodeNobodyWasRefusedFor(t *testing.T) {
	b := newBench(t, gatewayAndTwo()...).hold()
	b.s.feedConnected(true)
	b.run(time.Second)

	b.store.fail("2", errLimited)
	b.s.changed(2, 2)
	b.run(10 * time.Second)

	b.unanswered(3, 2)

	b.run(29 * time.Second)
	assert.False(t, b.closed(3), "29 seconds after it was named")

	// It is closed by the first read the registry refuses once its thirty
	// seconds are up. The only node being asked about is closed by now and
	// asked about eight seconds apart, then sixteen, so that read is the
	// one made 35 seconds after this node was named.
	b.run(7 * time.Second)
	assert.True(t, b.closed(3), "36 seconds after it was named")
	assert.True(t, b.closed(2))
	assert.False(t, b.closed(1), "a node the stream has not named is not closed")
	assert.Contains(t, b.wakes(), types.NodeID(3), "and it is told so")
}

// The same, and the registry is away rather than refusing: nothing is closed
// however long it lasts.
func TestARegistryThatIsAwayClosesNoNodeNobodyWasRefusedFor(t *testing.T) {
	b := newBench(t, gatewayAndTwo()...).hold()
	b.s.feedConnected(true)
	b.run(time.Second)

	b.store.fail("2", errRegistryDown)
	b.s.changed(2, 2)
	b.unanswered(3, 2)

	b.run(10 * time.Minute)
	assert.False(t, b.closed(3))
	assert.False(t, b.closed(2))
}

// What counts is the time between one refused read and the next. A read the
// registry answers in between is not counted, and takes nothing off.
//
// So a registry that refuses nearly everything closes the node nobody was
// refused for nearly as soon as one that refuses everything, whatever the odd
// answer says. And a registry that answers nearly everything does not close
// it at all: a refusal with answers either side of it adds no time.
func TestAnAnswerInBetweenDoesNotStartTheCountAgain(t *testing.T) {
	// answers gives the gateway's World, changed, once every `every`.
	answers := func(b *bench, every, d time.Duration) {
		revision := b.revision(1)

		for elapsed := time.Duration(0); elapsed < d; elapsed += every {
			revision++
			b.store.give(at(b.store.worlds["1"], revision))
			b.s.changed(1, revision)
			b.run(every)
		}
	}

	t.Run("one answer", func(t *testing.T) {
		b := newBench(t, gatewayAndTwo()...).hold()
		b.s.feedConnected(true)
		b.run(time.Second)

		b.store.fail("2", errLimited)
		b.s.changed(2, 2)
		b.unanswered(3, 2)
		b.run(20 * time.Second)

		answers(b, time.Second, time.Second)
		b.run(6 * time.Second)

		assert.False(t, b.closed(3), "27 seconds after it was named")

		// The answer cost the wait between the two refusals it fell
		// between, five seconds at the most, and no more than that.
		b.run(11 * time.Second)
		assert.True(t, b.closed(3), "38 seconds after it was named, one answer in between")
	})

	t.Run("an answer every ten seconds", func(t *testing.T) {
		b := newBench(t, gatewayAndTwo()...).hold()
		b.s.feedConnected(true)
		b.run(time.Second)

		b.store.fail("2", errLimited)
		b.store.fail("3", errLimited)
		b.s.changed(2, 2)
		b.unanswered(3, 2)

		answers(b, 10*time.Second, 90*time.Second)

		assert.True(t, b.closed(3), "ninety seconds of a registry that gave one read in ten seconds")
	})

	t.Run("an answer every second", func(t *testing.T) {
		b := newBench(t, gatewayAndTwo()...).hold()
		b.s.feedConnected(true)
		b.run(time.Second)

		b.store.fail("2", errLimited)
		b.s.changed(2, 2)
		b.unanswered(3, 2)

		answers(b, time.Second, 10*time.Minute)

		assert.True(t, b.closed(2), "the node the registry refuses is closed by its own refusals")
		assert.False(t, b.closed(3), "and the node nobody was refused for is not")
	})
}

// A refusal counts against a node from when the node was named, and not from
// the last refusal before that. The head's one refused read here is long
// before the node is named; the next is the node's own first read. That is
// one refusal for the node, and no time at all.
func TestRefusalFromBeforeANodeWasNamedDoesNotCountAgainstIt(t *testing.T) {
	for name, gap := range map[string]time.Duration{
		"moments before": 2 * time.Second,
		"an hour before": time.Hour,
	} {
		t.Run(name, func(t *testing.T) {
			b := newBench(t, gatewayAndTwo()...).hold()
			b.s.feedConnected(true)
			b.run(time.Second)

			// One refused read, and then nothing is asked: the node it
			// was about is gone.
			b.store.fail("2", errLimited)
			b.s.changed(2, 2)
			b.s.reads.Wait()
			b.s.forget(2)

			b.tick.advance(gap)

			b.store.fail("3", errLimited)
			b.s.changed(3, 2)
			b.s.reads.Wait()
			b.s.pump()

			assert.False(t, b.closed(3), "refused once, a moment after it was named")

			b.run(29 * time.Second)
			assert.False(t, b.closed(3), "29 seconds after it was named")

			b.run(7 * time.Second)
			assert.True(t, b.closed(3), "and closed once its own thirty seconds are up")
		})
	}
}

// # Who is read next
//
// Two hundred nodes are closed and the registry goes on refusing. A hundred
// more are then named. The closed nodes' retries do not take the whole queue:
// every one of the hundred is asked about within the time half the reads
// allow, and so each is closed in its turn rather than left served.
func TestClosedNodesDoNotKeepANamedNodeFromBeingAskedAbout(t *testing.T) {
	b := crowd(t, 300).hold()
	b.s.feedConnected(true)
	b.run(time.Second)

	b.store.failEvery(errLimited)

	for id := 1; id <= 200; id++ {
		b.s.changed(types.NodeID(id), 2) //nolint:gosec // test node ids are small
	}

	b.run(31 * time.Second)

	for id := 1; id <= 200; id++ {
		require.True(t, b.closed(types.NodeID(id)), "node %d", id) //nolint:gosec // test node ids are small
	}

	// The budget is spent, so the hundred are read from the queue.
	for id := 201; id <= 300; id++ {
		b.s.changed(types.NodeID(id), 2) //nolint:gosec // test node ids are small
	}

	b.s.reads.Wait()

	asked := func() int {
		n := 0

		for id := 201; id <= 300; id++ {
			if b.store.callsFor(registry.NodeID(uint64(id))) > 0 {
				n++
			}
		}

		return n
	}

	before := asked()
	b.run(time.Duration(100-before)*2*worldReadPace + time.Second)

	assert.Equal(t, 100, asked(), "every named node has been asked about, at half the reads")

	b.run(31 * time.Second)

	for id := 201; id <= 300; id++ {
		assert.True(t, b.closed(types.NodeID(id)), "node %d", id) //nolint:gosec // test node ids are small
	}
}

// Nodes closed by a registry that refused everything open again by themselves
// when it stops, at the pace: nobody has to name them again or restart
// anything. Closed nodes are asked about up to thirty seconds apart by then,
// so the first answer may be that long in coming when one node is closed; with
// two hundred, one of them is due within a moment, and the first answer makes
// the rest due at once.
func TestClosedNodesOpenAgainWhenTheRegistryAnswers(t *testing.T) {
	for name, tc := range map[string]struct {
		nodes  int
		within time.Duration
	}{
		"one node":          {nodes: 1, within: 31 * time.Second},
		"two hundred nodes": {nodes: 200, within: 26 * time.Second},
	} {
		t.Run(name, func(t *testing.T) {
			b := crowd(t, 300).hold()
			b.s.feedConnected(true)
			b.run(time.Second)

			b.store.failEvery(errLimited)

			for id := 1; id <= tc.nodes; id++ {
				key := registry.NodeID(uint64(id))
				b.store.give(at(b.store.worlds[key], 2))
				b.s.changed(types.NodeID(id), 2) //nolint:gosec // test node ids are small
			}

			b.run(2 * time.Minute)

			closed := func() int {
				n := 0

				for id := 1; id <= tc.nodes; id++ {
					if b.closed(types.NodeID(id)) { //nolint:gosec // test node ids are small
						n++
					}
				}

				return n
			}

			require.Equal(t, tc.nodes, closed(), "every named node is closed")

			b.store.failEvery(nil)

			took := time.Duration(0)
			for ; closed() > 0 && took < time.Minute; took += time.Second {
				b.run(time.Second)
			}

			t.Logf("%d closed nodes were all open %s after the registry answered again", tc.nodes, took)
			assert.LessOrEqual(t, took, tc.within)

			for id := 1; id <= tc.nodes; id++ {
				assert.Equal(t, int64(2), b.revision(types.NodeID(id))) //nolint:gosec // test node ids are small
			}
		})
	}
}

// Forty nodes the registry has rendered nothing for have devices that ask for
// their maps without pause, and the budget is spent. A hundred nodes the
// stream names are still read at half the reads or better, and no unrendered
// node is asked about more often than its own backoff allows.
func TestDevicesThatKeepAskingDoNotTakeTheQueue(t *testing.T) {
	b := crowd(t, 100).hold()
	b.s.budget(1, 8)

	for id := 101; id <= 140; id++ {
		b.store.fail(registry.NodeID(uint64(id)), registry.ErrNotRendered)
	}

	for id := 1; id <= 100; id++ {
		b.store.give(at(b.store.worlds[registry.NodeID(uint64(id))], 2))
		b.s.changed(types.NodeID(id), 2) //nolint:gosec // test node ids are small
	}

	step := b.s.pace / 2
	read := time.Duration(-1)

	for elapsed := time.Duration(0); elapsed < time.Minute; elapsed += step {
		for id := types.NodeID(101); id <= 140; id++ {
			b.s.own(id, 0)
		}

		b.s.reads.Wait()
		b.s.pump()
		b.s.reads.Wait()

		if read < 0 {
			done := true

			for id := types.NodeID(1); id <= 100; id++ {
				done = done && b.revision(id) == 2
			}

			if done {
				read = elapsed
			}
		}

		b.tick.advance(step)
	}

	assert.Positive(t, read)
	assert.LessOrEqual(t, read, 100*2*worldReadPace+time.Second, "the named nodes had half the reads or better")

	// Asked at 0, 5, 15 and 35 seconds: four times in the minute, whatever
	// the device did.
	for id := 101; id <= 140; id++ {
		assert.LessOrEqual(t, b.store.callsFor(registry.NodeID(uint64(id))), 4, "node %d", id)
	}
}

// A node the registry has rendered nothing for is asked about again after
// five seconds, then ten, twenty, forty, and a minute from then on, whether
// the registry answers or refuses.
func TestANodeWithNothingRenderedIsAskedAboutLessAndLess(t *testing.T) {
	for name, later := range map[string]error{"answered": registry.ErrNotRendered, "refused": errLimited} {
		t.Run(name, func(t *testing.T) {
			b := newBench(t, gatewayAndTwo()...)
			b.store.fail("2", registry.ErrNotRendered)

			var asked []time.Duration

			calls := 0

			for elapsed := time.Duration(0); elapsed <= 4*time.Minute; elapsed += time.Second {
				b.s.own(2, 0)
				b.s.reads.Wait()

				if n := b.store.callsFor("2"); n > calls {
					calls = n

					asked = append(asked, elapsed)

					b.store.fail("2", later)
				}

				b.tick.advance(time.Second)
			}

			assert.Equal(t, []time.Duration{
				0, 5 * time.Second, 15 * time.Second, 35 * time.Second, 75 * time.Second,
				135 * time.Second, 195 * time.Second,
			}, asked)
		})
	}
}

// # A restart is not an answer
//
// The registry refuses a node's changed World, and the head is restarted every
// 25 seconds. The node is closed thirty seconds after the refusals began, as
// it would have been with no restart, and every head after that starts with
// it closed.
func TestRestartingTheHeadDoesNotStartTheGraceAgain(t *testing.T) {
	var (
		worlds map[types.NodeID]*registry.World
		marks  WorldMarks
		at     time.Time
	)

	start := func() *bench {
		b := newBench(t, gatewayAndTwo()...)
		b.store.fail("2", errLimited)

		if worlds == nil {
			b.hold()
			at = b.tick.now()
			b.s.feedConnected(true)
			b.s.changed(2, 7)
			b.s.reads.Wait()

			return b
		}

		b.tick.advance(at.Sub(b.tick.now()))
		b.s.load(worlds, marks)
		b.s.feedConnected(true)

		return b
	}

	began := time.Time{}

	for run := range 20 {
		b := start()
		if run == 0 {
			began = b.tick.now()
		}

		for elapsed := time.Duration(0); elapsed < 25*time.Second; elapsed += time.Second {
			if b.tick.now().Sub(began) > 31*time.Second {
				require.True(t, b.closed(2), "run %d, %s after the refusals began", run, b.tick.now().Sub(began))
				require.Empty(t, b.full(2, 1).Peers)
			}

			b.run(time.Second)
		}

		worlds, marks = b.s.snapshot()
		at = b.tick.now()

		if run == 0 {
			require.False(t, b.closed(2), "25 seconds in")
			require.Contains(t, marks.Refused, types.NodeID(2), "when its refusals began is written down")
		} else {
			require.Equal(t, []types.NodeID{2}, marks.Closed)
		}
	}
}

// A node that was closed when the head stopped is closed when it starts, and
// stays so while the registry cannot be reached: nothing has said it may have
// its paths back. A read opens it. A head whose grace is zero closes nothing
// it finds in the file.
func TestANodeClosedBeforeARestartIsClosedAfterIt(t *testing.T) {
	b := newBench(t, gatewayAndTwo()...).hold()
	b.s.feedConnected(true)
	b.run(time.Second)
	b.store.fail("2", errLimited)
	b.s.changed(2, 7)
	b.run(31 * time.Second)
	require.True(t, b.closed(2))

	worlds, marks := b.s.snapshot()
	require.Equal(t, []types.NodeID{2}, marks.Closed)

	restarted := newBench(t, gatewayAndTwo()...)
	restarted.tick.advance(time.Hour)
	restarted.store.failEvery(errRegistryDown)
	restarted.s.load(worlds, marks)

	assert.True(t, restarted.closed(2), "at once")
	assert.Empty(t, restarted.full(2, 1).Peers)
	assert.Len(t, restarted.full(3, 1).Peers, 1, "no other node is")

	restarted.run(10 * time.Minute)
	assert.True(t, restarted.closed(2), "ten minutes of a registry that is away")

	restarted.store.failEvery(nil)
	restarted.store.give(at(restarted.store.worlds["2"], 7))
	restarted.run(31 * time.Second)
	assert.False(t, restarted.closed(2))

	never := newBench(t, gatewayAndTwo()...)
	never.s.grace = 0
	never.s.load(worlds, marks)
	assert.False(t, never.closed(2))
}

// # What the registration hands over
//
// A node is closed, waiting for revision 5. A registration answers with its
// World at revision 1: the node stays closed and stays owed its read. One at
// revision 5 opens it. And a World that names another node is not held at all.
func TestAWorldHandedOverDoesNotTakeOffWhatTheStreamNamed(t *testing.T) {
	b := newBench(t, gatewayAndTwo()...).hold()
	b.s.feedConnected(true)
	b.run(time.Second)
	b.store.fail("2", errLimited)
	b.s.changed(2, 5)
	b.run(31 * time.Second)
	require.True(t, b.closed(2))

	b.s.seed(2, at(b.store.worlds["2"], 1))
	assert.True(t, b.closed(2), "an older World than the one named does not open it")

	_, marks := b.s.snapshot()
	assert.Equal(t, map[types.NodeID]int64{2: 5}, marks.Changed)

	b.s.seed(2, at(b.store.worlds["2"], 5))
	assert.False(t, b.closed(2))
	assert.Equal(t, int64(5), b.revision(2))

	b.s.seed(3, at(b.store.worlds["1"], 9))
	assert.Equal(t, int64(1), b.revision(3), "another node's World is not filed under this one")
}

// # What is kept
//
// The stream names ids this head has no node for. What the registry says of
// each is held like any other answer, and dropped when the head says which
// nodes it has; a node it has, and a World it holds, are kept.
func TestAnswersAboutNodesTheHeadDoesNotHaveAreDropped(t *testing.T) {
	b := newBench(t, gatewayAndTwo()...).hold()

	for id := types.NodeID(100); id < 150; id++ {
		b.s.changed(id, 1)
	}

	b.s.reads.Wait()

	b.s.mu.Lock()
	held := len(b.s.entries)
	b.s.mu.Unlock()
	require.Equal(t, 53, held)

	b.s.keep([]types.NodeID{1, 2, 100})

	b.s.mu.Lock()
	defer b.s.mu.Unlock()

	assert.Len(t, b.s.entries, 4, "the three it holds a World for, and the one it has a node for")
	assert.Contains(t, b.s.entries, types.NodeID(3), "a World held is kept though the head named no such node")
	assert.Contains(t, b.s.entries, types.NodeID(100))
}

// # What is written down
//
// The store says when what it would write to the disk has changed: when a
// read lands, and when a node is closed.
func TestTheStoreSaysWhenTheFileIsOutOfDate(t *testing.T) {
	b := newBench(t, gatewayAndTwo()...).hold()
	b.s.feedConnected(true)

	unsaved := func() bool {
		select {
		case <-b.s.unsaved:
			return true
		default:
			return false
		}
	}

	unsaved()

	b.run(61 * time.Minute) // the audit: nothing changed
	require.Equal(t, 3, b.store.totalCalls())
	assert.False(t, unsaved(), "a World read and found the same")

	b.store.gate("2")
	b.store.give(at(b.store.worlds["2"], 2))
	b.s.changed(2, 2)
	require.True(t, unsaved(), "the event")

	b.store.release("2")
	b.s.reads.Wait()
	assert.True(t, unsaved(), "the read landing")

	b.store.fail("3", errLimited)
	b.s.changed(3, 2)
	b.s.reads.Wait()
	unsaved()

	b.run(29 * time.Second)
	unsaved()
	b.run(2 * time.Second)
	require.True(t, b.closed(3))
	assert.True(t, unsaved(), "the node closing")
}

// What the head counts as the registry refusing it: the time between one read
// that counts and the next, and no more than five seconds of it. A 429 always
// counts. A fault counts once for each line the stream has delivered. A read
// that is answered, and a registry that is away, end the stretch and take
// nothing off.
func TestWhatTheHeadCountsAsTheRegistryRefusingIt(t *testing.T) {
	type heard struct {
		after  time.Duration
		result readResult
		line   bool // the stream delivered a line before it
	}

	const s = time.Second

	for name, tc := range map[string]struct {
		heard []heard
		want  time.Duration
	}{
		"one refusal is no time": {
			[]heard{{0, readRefused, false}}, 0,
		},
		"refused, and refused again": {
			[]heard{{0, readRefused, false}, {2 * s, readRefused, false}, {3 * s, readRefused, false}}, 5 * s,
		},
		"two refusals forty seconds apart count five": {
			[]heard{{0, readRefused, false}, {40 * s, readRefused, false}}, 5 * s,
		},
		"and an hour apart": {
			[]heard{{0, readRefused, false}, {time.Hour, readRefused, false}, {2 * s, readRefused, false}}, 7 * s,
		},
		"a World given in between is not counted and takes nothing off": {
			[]heard{
				{0, readRefused, false},
				{2 * s, readRefused, false},
				{s, readGave, false},
				{s, readRefused, false},
				{3 * s, readRefused, false},
			},
			5 * s,
		},
		"nor is a definite none": {
			[]heard{
				{0, readRefused, false},
				{2 * s, readRefused, false},
				{s, readNone, false},
				{s, readRefused, false},
				{3 * s, readRefused, false},
			},
			5 * s,
		},
		"nor is a registry that was away in between": {
			[]heard{
				{0, readRefused, false},
				{2 * s, readRefused, false},
				{s, readUnreached, false},
				{s, readRefused, false},
				{3 * s, readRefused, false},
			},
			5 * s,
		},
		"a fault counts when the stream has said something since the last": {
			[]heard{{0, readFaulted, true}, {2 * s, readFaulted, true}}, 2 * s,
		},
		"and does not when it has not": {
			[]heard{{0, readFaulted, true}, {2 * s, readFaulted, false}, {2 * s, readFaulted, false}}, 0,
		},
		"one fault is counted for each line": {
			[]heard{
				{0, readFaulted, true},
				{5 * s, readFaulted, false},
				{5 * s, readFaulted, false},
				{5 * s, readFaulted, true},
			},
			5 * s,
		},
		"a fault that is not counted does not end the stretch": {
			[]heard{{0, readRefused, false}, {2 * s, readFaulted, false}, {2 * s, readRefused, false}}, 4 * s,
		},
		"a 200 that is not the node's World is a fault": {
			[]heard{{0, readUnusable, true}, {2 * s, readUnusable, true}, {2 * s, readUnusable, false}}, 2 * s,
		},
	} {
		t.Run(name, func(t *testing.T) {
			b := newBench(t, gatewayAndTwo()...)
			b.s.feedConnected(true)

			b.s.mu.Lock()
			defer b.s.mu.Unlock()

			b.s.line = false

			for _, h := range tc.heard {
				b.tick.advance(h.after)

				if h.line {
					b.s.line = true
				}

				b.s.heard(h.result, b.s.now())
			}

			assert.Equal(t, tc.want, b.s.refusedTotal)
		})
	}
}

// What is counted against one node is what was counted since it was named.
func TestRefusalCountsAgainstANodeFromWhenItWasNamed(t *testing.T) {
	hear := func(b *bench, after time.Duration, result readResult) {
		b.tick.advance(after)

		b.s.mu.Lock()
		defer b.s.mu.Unlock()

		b.s.heard(result, b.s.now())
	}

	against := func(b *bench, nodeID types.NodeID) time.Duration {
		b.s.mu.Lock()
		defer b.s.mu.Unlock()

		return b.s.refusedFor(b.s.entries[nodeID])
	}

	t.Run("named between two refusals", func(t *testing.T) {
		b := newBench(t, gatewayAndTwo()...).hold()
		b.s.feedConnected(true)

		hear(b, 0, readRefused)
		b.tick.advance(2 * time.Second)
		b.unanswered(3, 2)
		hear(b, 3*time.Second, readRefused)

		assert.Equal(t, 3*time.Second, against(b, 3), "the three seconds since it was named, of the five")

		hear(b, 4*time.Second, readRefused)
		assert.Equal(t, 7*time.Second, against(b, 3))
	})

	t.Run("named after a refusal that an answer then followed", func(t *testing.T) {
		b := newBench(t, gatewayAndTwo()...).hold()
		b.s.feedConnected(true)

		hear(b, 0, readRefused)
		b.tick.advance(2 * time.Second)
		b.unanswered(3, 2)
		hear(b, time.Second, readGave)
		hear(b, time.Second, readRefused)
		hear(b, 2*time.Second, readRefused)

		assert.Equal(t, 2*time.Second, against(b, 3), "the two seconds between the last two refusals")
	})

	t.Run("named long after the last refusal", func(t *testing.T) {
		b := newBench(t, gatewayAndTwo()...).hold()
		b.s.feedConnected(true)

		hear(b, 0, readRefused)
		b.tick.advance(time.Hour)
		b.unanswered(3, 2)
		hear(b, time.Second, readRefused)

		assert.Zero(t, against(b, 3), "the five seconds that hour counts for are from before it was named")

		hear(b, time.Second, readRefused)
		assert.Equal(t, time.Second, against(b, 3))
	})

	t.Run("named again while it waits", func(t *testing.T) {
		b := newBench(t, gatewayAndTwo()...).hold()
		b.s.feedConnected(true)

		b.unanswered(3, 2)
		hear(b, 0, readRefused)
		hear(b, 4*time.Second, readRefused)
		b.s.changed(3, 3)
		hear(b, 4*time.Second, readRefused)

		assert.Equal(t, 8*time.Second, against(b, 3), "what was counted before it was named again is kept")
	})
}

// A 200 that is not the node's World is said at Error with the node and the
// size of what came, and once a minute for a node however often it comes.
func TestAnUnusableAnswerIsSaidOnceAMinuteForANode(t *testing.T) {
	b := newBench(t, gatewayAndTwo()...).hold()
	b.s.feedConnected(true)
	b.run(time.Second)

	logs := captureLogs(t)
	said := func() int {
		b.s.reads.Wait()

		return strings.Count(logs.String(), "what is not this node's world")
	}

	b.store.fail("2", &registry.BodyError{Size: 9 << 20, Err: errTooLarge})
	b.s.changed(2, 2)
	b.run(50 * time.Second)

	require.Greater(t, b.store.callsFor("2"), 5, "asked many times")
	assert.Equal(t, 1, said())
	assert.Contains(t, logs.String(), `"level":"error"`)
	assert.Contains(t, logs.String(), `"node.id":2`)
	assert.Contains(t, logs.String(), `"body.bytes":9437184`)

	b.run(time.Minute)
	assert.Equal(t, 2, said(), "and again a minute on")
}

// A node that is waiting in the queue and is named again keeps its place. It
// is not sent to the back, and it does not go ahead of the nodes named before
// it.
func TestANodeNamedAgainKeepsItsPlaceInTheQueue(t *testing.T) {
	const nodes = 600

	b := crowd(t, nodes).hold()
	b.s.feedConnected(true)
	b.run(time.Second)

	name := func(id int, revision int64) {
		key := registry.NodeID(uint64(id)) //nolint:gosec // test node ids are small
		b.store.give(at(b.store.worlds[key], revision))
		b.s.changed(types.NodeID(id), revision) //nolint:gosec // test node ids are small
	}

	read := func(id int) int64 {
		b.s.reads.Wait()

		return b.revision(types.NodeID(id)) //nolint:gosec // test node ids are small
	}

	// Each a millisecond after the last, so that the order is the order
	// they were named in.
	for id := 1; id <= nodes; id++ {
		name(id, 2)
		b.tick.advance(time.Millisecond)
	}

	b.run(2 * worldReadPace)

	first := 1
	for first <= nodes && read(first) == 2 {
		first++
	}

	require.Less(t, first, nodes-100, "more than a hundred are waiting in the queue")

	early := first + 40

	name(early, 3)
	name(nodes, 3)

	b.run(time.Second)
	assert.EqualValues(t, 1, read(nodes), "the last named has not gone ahead of the queue")
	assert.EqualValues(t, 1, read(early), "nor has the one forty places in")

	// Forty places at eight a second, and the second already run.
	b.run(5 * time.Second)
	assert.EqualValues(t, 3, read(early), "it is read in the place it had")
	assert.EqualValues(t, 1, read(nodes), "and the last named is still waiting")
}

// closesAfter runs the bench a quarter of a second at a time until the node is
// closed, and answers how long that took; or limit, if it never was.
func closesAfter(b *bench, nodeID types.NodeID, limit time.Duration) time.Duration {
	b.t.Helper()

	for elapsed := time.Duration(0); elapsed < limit; elapsed += 250 * time.Millisecond {
		if b.closed(nodeID) {
			return elapsed
		}

		b.run(250 * time.Millisecond)
	}

	return limit
}

// # What counts toward the grace
//
// Time counts only across the gap between one read the registry refused and
// the next, and no more than five seconds of any gap. So the head's own
// waiting is not the registry refusing: a read refused, forty seconds in which
// the head asks nothing, and a second read refused is two refusals five
// seconds apart as far as the grace goes, not forty seconds of refusal.
func TestTheHeadsOwnWaitingIsNotTheRegistryRefusing(t *testing.T) {
	b := newBench(t, gatewayAndTwo()...).hold()
	b.s.feedConnected(true)
	b.run(time.Second)

	b.store.fail("2", errLimited)
	b.s.changed(2, 2)
	b.s.reads.Wait()
	require.Equal(t, 1, b.store.callsFor("2"), "refused once")

	// Forty seconds in which nothing is asked of the registry.
	b.tick.advance(40 * time.Second)
	b.run(time.Second)

	require.GreaterOrEqual(t, b.store.callsFor("2"), 2, "and refused again")
	assert.False(t, b.closed(2), "two reads refused do not close a node, however far apart")

	// From here the registry goes on refusing, and the node is asked about
	// a quarter of a second later, then at twice the wait each time up to
	// five seconds. Five seconds were counted for the gap, so the rest of
	// the thirty take twenty-five more of refusal, and the node is closed
	// by the first read refused after that.
	after := closesAfter(b, 2, time.Minute)
	t.Logf("closed %s after the second refusal", after+time.Second)

	assert.GreaterOrEqual(t, after, 24*time.Second)
	assert.LessOrEqual(t, after, 29*time.Second)
}

// The registry refuses every read. Every node the stream names is closed
// thirty seconds after it was named and not before, and a node the stream has
// not named is not closed.
func TestARegistryRefusingEveryReadClosesEachNamedNodeAtTheGrace(t *testing.T) {
	const (
		first = 8  // named at one instant
		later = 30 // named one a second after that
	)

	b := crowd(t, first+later+10).hold()
	b.s.feedConnected(true)
	b.run(time.Second)

	b.store.failEvery(errLimited)

	named := map[types.NodeID]time.Duration{}
	closed := map[types.NodeID]time.Duration{}

	for id := 1; id <= first; id++ {
		b.s.changed(types.NodeID(id), 2) //nolint:gosec // test node ids are small

		named[types.NodeID(id)] = 0 //nolint:gosec // test node ids are small
	}

	const step = 250 * time.Millisecond

	for elapsed := time.Duration(0); elapsed < 70*time.Second; elapsed += step {
		if n := int(elapsed / time.Second); elapsed%time.Second == 0 && n >= 1 && n <= later {
			id := types.NodeID(first + n) //nolint:gosec // test node ids are small
			b.s.changed(id, 2)

			named[id] = elapsed
		}

		b.run(step)

		for id := range named {
			if _, done := closed[id]; !done && b.closed(id) {
				closed[id] = elapsed + step
			}
		}
	}

	require.Len(t, closed, first+later, "every named node is closed")

	for id, at := range closed {
		took := at - named[id]

		assert.GreaterOrEqual(t, took, 30*time.Second, "node %d was closed after %s", id, took)
		assert.LessOrEqual(t, took, 31*time.Second, "node %d was closed after %s", id, took)
	}

	for id := first + later + 1; id <= first+later+10; id++ {
		assert.False(t, b.closed(types.NodeID(id)), "node %d was never named", id) //nolint:gosec // test node ids are small
	}
}

// mostly is a registry that refuses nine reads in ten and answers the tenth.
type mostly struct {
	inner *fakeWorlds

	mu sync.Mutex
	n  int
}

func (m *mostly) World(ctx context.Context, id string) (*registry.World, error) {
	m.mu.Lock()
	m.n++
	answer := m.n%10 == 0
	m.mu.Unlock()

	if !answer {
		return nil, registry.ErrRateLimited
	}

	return m.inner.World(ctx, id)
}

// The registry refuses nine reads in ten. The gap either side of an answered
// read is not counted, which is two gaps in ten, so the grace runs at four
// fifths of the clock: a node nobody was refused for is closed 37.5 seconds
// after it was named, where a registry refusing everything closes it at 30.
func TestARegistryRefusingNineReadsInTenClosesANodeAfterThirtySevenSeconds(t *testing.T) {
	const nodes = 400

	b := crowd(t, nodes+1).hold()
	b.s.feedConnected(true)
	b.run(time.Second)

	b.s.source = &mostly{inner: b.store}

	for id := 1; id <= nodes; id++ {
		b.store.give(at(b.store.worlds[registry.NodeID(uint64(id))], 2))
	}

	// One node whose read never comes back, named before any read is
	// refused; and four hundred the registry is asked about, eight a
	// second once the budget is spent.
	b.unanswered(nodes+1, 2)

	for id := 1; id <= nodes; id++ {
		b.s.changed(types.NodeID(id), 2) //nolint:gosec // test node ids are small
	}

	after := closesAfter(b, nodes+1, 2*time.Minute)
	t.Logf("nine reads in ten refused: a node nobody was refused for is closed after %s", after)

	assert.GreaterOrEqual(t, after, 36*time.Second)
	assert.LessOrEqual(t, after, 39*time.Second)
}

// # Every call is in the budget
//
// calls has a call that waits for the budget wait on the bench's clock: the
// clock is wound on, and the queue is given its turn as the store's own loop
// gives it in that time.
func (b *bench) calls() *bench {
	b.s.sleep = func(ctx context.Context, d time.Duration) error {
		err := ctx.Err()
		if err != nil {
			return err
		}

		b.tick.advance(d)
		b.s.reads.Wait()
		b.s.pump() //nolint:contextcheck // a read has a deadline of its own, not the waiting call's
		b.s.reads.Wait()

		return nil
	}

	return b
}

// A registration, a key rotation and the stream's own request are paid for
// from the budget the reads are paid from. While it holds one they are made at
// once; a read named after they have emptied it waits; and a call that finds
// it empty waits for the budget to earn one and is made ahead of that read.
func TestACallThatIsNotAReadIsPaidForFromTheSameBudget(t *testing.T) {
	b := crowd(t, 2).hold().calls()
	b.s.budget(3, 8)

	start := b.tick.now()

	for range 3 {
		require.NoError(t, b.s.admit(t.Context()))
	}

	assert.Zero(t, b.tick.now().Sub(start), "the budget held three, and they are made at once")

	b.store.give(at(b.store.worlds["1"], 2))
	b.s.changed(1, 2)
	b.s.reads.Wait()
	assert.Zero(t, b.store.callsFor("1"), "nothing is left for a read")

	require.NoError(t, b.s.admit(t.Context()))
	assert.Equal(t, worldReadPace, b.tick.now().Sub(start), "a fourth call waits for the budget to earn it")
	assert.Zero(t, b.store.callsFor("1"), "and is made ahead of the read")

	b.run(worldReadPace + worldReadPace/2)
	assert.Equal(t, 1, b.store.callsFor("1"), "the next the budget earns is the read's")
	assert.Equal(t, int64(2), b.revision(1))
}

// Five hundred devices register at once. From a full budget the first 480 are
// recorded with the registry without waiting and the rest eight a second, so
// the last has waited two and a half seconds.
//
// When nodes are waiting to be read as well, the calls do not take every
// read: a call and the queue take turn about, four a second each, so that
// registrations cannot hold back the read of a node that changed.
func TestFiveHundredRegistrationsAtOnce(t *testing.T) {
	t.Run("from a full budget", func(t *testing.T) {
		b := crowd(t, 1).hold().calls()
		start := b.tick.now()

		for range 500 {
			require.NoError(t, b.s.admit(t.Context()))
		}

		assert.Equal(t, 20*worldReadPace, b.tick.now().Sub(start))
	})

	t.Run("while two thousand nodes wait to be read", func(t *testing.T) {
		b := crowd(t, 2000).hold().calls()

		for id := 1; id <= 2000; id++ {
			b.store.give(at(b.store.worlds[registry.NodeID(uint64(id))], 2))
			b.s.changed(types.NodeID(id), 2) //nolint:gosec // test node ids are small
		}

		b.s.reads.Wait()
		require.Equal(t, types.DefaultRegistryReadBurst, b.store.totalCalls(), "the budget is spent on reads")

		start, read := b.tick.now(), b.store.totalCalls()

		for range 500 {
			require.NoError(t, b.s.admit(t.Context()))
		}

		took := b.tick.now().Sub(start)
		reads := b.store.totalCalls() - read

		t.Logf("500 calls took %s, and %d nodes were read meanwhile", took, reads)

		assert.InDelta(t, (1000 * worldReadPace).Seconds(), took.Seconds(), 1, "a call every other pace")
		assert.InDelta(t, 500, reads, 4, "and a read every other pace")
	})
}

// A call that cannot be paid for inside the time a call may take is not made,
// and whoever asked is told the head is busy, which is theirs to try again.
// It does not go on being counted as waiting.
func TestACallThatWaitsTooLongIsNotMade(t *testing.T) {
	b := crowd(t, 1).hold()
	b.s.budget(1, 8)

	// The wait is bounded by what a call may take, whatever the caller's
	// own context allows.
	b.s.sleep = func(ctx context.Context, _ time.Duration) error {
		deadline, bounded := ctx.Deadline()
		assert.True(t, bounded, "the wait for the budget has an end")
		assert.LessOrEqual(t, time.Until(deadline), registryCallWait)

		return context.DeadlineExceeded
	}

	batcher := &Batcher{mapper: b.m}

	require.NoError(t, batcher.AdmitRegistryCall(t.Context()), "the budget held one")

	err := batcher.AdmitRegistryCall(t.Context())
	require.ErrorIs(t, err, registry.ErrBusy)
	require.ErrorIs(t, err, context.DeadlineExceeded)

	// The call that gave up is not still in front of the reads.
	b.store.give(at(b.store.worlds["1"], 2))
	b.s.changed(1, 2)
	b.run(2 * worldReadPace)
	assert.Equal(t, int64(2), b.revision(1))

	assert.NoError(t, (&Batcher{mapper: &mapper{}}).AdmitRegistryCall(t.Context()), "a head with no registry counts nothing")
}

// A call leaves the next read to the queue. If the queue has emptied by then,
// the call after it is not kept waiting for a read nobody is going to make.
func TestACallDoesNotWaitForAQueueThatHasEmptied(t *testing.T) {
	b := crowd(t, 2).hold()
	b.s.budget(1, 8)

	// As [bench.calls], and giving up where the store's own wait would
	// have long since ended.
	sleeps := 0
	b.s.sleep = func(context.Context, time.Duration) error {
		if sleeps++; sleeps > 100 {
			return context.DeadlineExceeded
		}

		b.tick.advance(worldReadPace / 4)
		b.s.reads.Wait()
		b.s.pump() //nolint:contextcheck // a read has a deadline of its own, not the waiting call's
		b.s.reads.Wait()

		return nil
	}

	require.NoError(t, b.s.admit(t.Context()), "the budget held one")

	// A node waits to be read, and a call is made ahead of it: the next
	// read the budget earns is the queue's.
	b.store.give(at(b.store.worlds["1"], 2))
	b.s.changed(1, 2)
	b.run(worldReadPace / 2)
	require.NoError(t, b.s.admit(t.Context()))
	require.Zero(t, b.store.callsFor("1"))

	// The node is deleted before the queue reaches it.
	b.s.forget(1)

	began := b.tick.now()

	require.NoError(t, b.s.admit(t.Context()), "the next call is made when the budget has earned it")
	assert.LessOrEqual(t, b.tick.now().Sub(began), 2*worldReadPace)
}

// # Closed nodes have a share of the reads, not all of them
//
// Ten nodes are closed and the registry goes on refusing them, and only them.
// Forty other nodes change. Each of the forty is read in its turn, no later
// than it would be at half the pace, and none of them is closed for the
// refusals the ten are getting.
func TestNodesTheRegistryKeepsRefusingDoNotKeepTheRestFromBeingRead(t *testing.T) {
	const (
		shut  = 10
		named = 40
	)

	b := crowd(t, shut+named).hold()
	b.s.budget(2, 8)
	b.s.feedConnected(true)
	b.run(time.Second)

	for id := 1; id <= shut; id++ {
		b.store.fail(registry.NodeID(uint64(id)), errLimited)
		b.s.changed(types.NodeID(id), 2) //nolint:gosec // test node ids are small
	}

	b.run(36 * time.Second)

	for id := 1; id <= shut; id++ {
		require.True(t, b.closed(types.NodeID(id)), "node %d", id) //nolint:gosec // test node ids are small
	}

	for id := shut + 1; id <= shut+named; id++ {
		b.store.give(at(b.store.worlds[registry.NodeID(uint64(id))], 2))
		b.s.changed(types.NodeID(id), 2) //nolint:gosec // test node ids are small
	}

	unread := func() int {
		n := 0

		for id := shut + 1; id <= shut+named; id++ {
			if b.revision(types.NodeID(id)) != 2 { //nolint:gosec // test node ids are small
				n++
			}
		}

		return n
	}

	var took time.Duration

	for ; unread() > 0 && took < time.Minute; took += worldReadPace {
		b.run(worldReadPace)
	}

	t.Logf("%d nodes named beside %d closed and refused: all read after %s", named, shut, took)

	assert.LessOrEqual(t, took, named*2*worldReadPace, "half the reads at the least")

	for id := 1; id <= shut+named; id++ {
		assert.Equal(t, id <= shut, b.closed(types.NodeID(id)), "node %d", id) //nolint:gosec // test node ids are small
	}
}

// A closed node the registry would now answer about is not left behind a long
// queue of other nodes: every other read goes to the closed first, so it is
// open again within a moment of the registry answering at all.
func TestAClosedNodeIsNotLeftBehindALongQueue(t *testing.T) {
	const others = 200

	b := crowd(t, others+1).hold()
	b.s.budget(1, 8)
	b.s.feedConnected(true)
	b.run(time.Second)

	shut := types.NodeID(others + 1)
	key := registry.NodeID(shut.Uint64())

	b.store.fail(key, errLimited)
	b.s.changed(shut, 2)
	b.run(36 * time.Second)
	require.True(t, b.closed(shut))

	// The registry answers again, and two hundred other nodes change.
	b.store.give(at(b.store.worlds[key], 2))

	for id := 1; id <= others; id++ {
		b.store.give(at(b.store.worlds[registry.NodeID(uint64(id))], 2))
		b.s.changed(types.NodeID(id), 2) //nolint:gosec // test node ids are small
	}

	// The first read answered makes the closed node due, and the next
	// read but one is its own.
	var took time.Duration

	for ; b.closed(shut) && took < time.Minute; took += worldReadPace {
		b.run(worldReadPace)
	}

	t.Logf("a closed node behind %d named: open after %s", others, took)

	assert.LessOrEqual(t, took, 4*worldReadPace)
}

// # A peer left out of a map
//
// A map is built for a node while the first read of one of its peers is still
// in the air. The build waits two seconds for it and goes ahead without the
// peer. When the read lands, the node that can see the peer is built again,
// and that map shows it.
func TestAPeerLeftOutOfAMapIsShownWhenItsWorldLands(t *testing.T) {
	worlds := gatewayAndTwo()
	b := newBench(t, worlds...)

	b.s.seed(1, worlds[0])
	b.s.seed(2, worlds[1])
	b.store.gate("3")

	began := time.Now()
	resp := b.full(1, 2, 3)

	assert.GreaterOrEqual(t, time.Since(began), registryPeerTimeout, "the build waited for the peer")
	assert.Equal(t, []int64{2}, peerIDs(resp.Peers), "and went ahead without it")
	assert.Empty(t, resp.PeersRemoved, "saying nothing about it")

	b.store.release("3")

	assert.ElementsMatch(t, []types.NodeID{3, 1}, b.wakes(), "the peer, and the node whose map left it out")
	assert.Equal(t, []int64{2, 3}, peerIDs(b.full(1, 2, 3).Peers))

	// It is said once. A later read of the peer that changes nothing it
	// shows wakes nobody else.
	b.store.give(at(worlds[2], 2))
	b.s.changed(3, 2)
	assert.Equal(t, []types.NodeID{3}, b.wakes())
}

// town is a registry of `networks` gateways with four devices each: a gateway
// has a path to each of its devices, and a device the path back. It answers
// the Worlds by head node id, and for each node the peers it is to be shown.
func town(networks int) (map[string]*registry.World, map[types.NodeID][]int64) {
	worlds := map[string]*registry.World{}
	shown := map[types.NodeID][]int64{}

	for n := range networks {
		gateway := n*5 + 1
		gatewayAt := fmt.Sprintf("fd00:%x::1", n+1)

		var paths []registry.Filter

		for d := 1; d <= 4; d++ {
			device := gateway + d
			deviceAt := fmt.Sprintf("fd00:%x::%x", n+1, d+1)
			path := registry.Filter{Src: gatewayAt + "/128", Dst: deviceAt + "/128", Ports: []int{443}}
			paths = append(paths, path)

			key := registry.NodeID(uint64(device)) //nolint:gosec // test node ids are small
			worlds[key] = world(key, "acme", fmt.Sprintf("d%d", device), []string{deviceAt}, path)

			shown[types.NodeID(device)] = []int64{int64(gateway)}                              //nolint:gosec // test node ids are small
			shown[types.NodeID(gateway)] = append(shown[types.NodeID(gateway)], int64(device)) //nolint:gosec // test node ids are small
		}

		key := registry.NodeID(uint64(gateway)) //nolint:gosec // test node ids are small
		worlds[key] = world(key, "acme", fmt.Sprintf("g%d", gateway), []string{gatewayAt}, paths...)
	}

	return worlds, shown
}

// # A cold start
//
// A thousand nodes ask for their maps at once from a head that has just
// started, each map offered every other node as a peer. The budget reads 480
// Worlds at once and the rest eight a second, so the last is read 65 seconds
// on.
//
// With no file, a node whose World has not been read is refused its map until
// it is, and a map built meanwhile leaves out the peers not yet read. Each
// World that lands has its own node built again, and the nodes that can see it
// if a map left it out: the builds are the first thousand, one more for each
// node, and one for each path's two ends at the most, not a thousand each.
//
// With a file, every node is served the World written there from the first
// build, complete, while the same reads are made; a read that finds what the
// file said wakes nobody, so there are the first thousand builds and no more.
func TestAColdStartOfAThousandNodes(t *testing.T) {
	const networks = 200

	for _, withFile := range []bool{false, true} {
		t.Run(fmt.Sprintf("file %v", withFile), func(t *testing.T) {
			worlds, shown := town(networks)
			nodes := len(worlds)

			b := newBench(t)
			b.store.worlds = worlds
			b.s.feedConnected(true)

			if withFile {
				disk := map[types.NodeID]*registry.World{}
				for id := 1; id <= nodes; id++ {
					disk[types.NodeID(id)] = worlds[registry.NodeID(uint64(id))] //nolint:gosec // test node ids are small
				}

				b.s.load(disk, WorldMarks{})
			}

			var builds, refused, firstRefused int

			whole := map[types.NodeID]bool{}

			// build is one node's whole map, offered every other node.
			build := func(nodeID types.NodeID) {
				resp := &tailcfg.MapResponse{
					Node:          worldNode(int64(nodeID), "100.64.0.9"), //nolint:gosec // test node ids are small
					PacketFilters: map[string][]tailcfg.FilterRule{"base": {{SrcIPs: []string{"*"}}}},
				}

				for peer := 1; peer <= nodes; peer++ {
					if types.NodeID(peer) != nodeID { //nolint:gosec // test node ids are small
						resp.Peers = append(resp.Peers, worldNode(int64(peer), "100.64.0.8"))
					}
				}

				builds++

				err := b.m.rewriteFromRegistry(nodeID, resp)
				if err != nil {
					refused++

					return
				}

				got := peerIDs(resp.Peers)
				slices.Sort(got)

				whole[nodeID] = slices.Equal(got, shown[nodeID])
			}

			for id := 1; id <= nodes; id++ {
				build(types.NodeID(id)) //nolint:gosec // test node ids are small
			}

			firstRefused = refused
			firstWhole := len(whole)

			for _, ok := range whole {
				if !ok {
					firstWhole--
				}
			}

			var (
				step     = b.s.pace / 2
				complete = time.Duration(-1)
				read     = time.Duration(-1)
			)

			for elapsed := time.Duration(0); elapsed < 3*time.Minute; elapsed += step {
				b.s.reads.Wait()
				b.s.pump()

				woken := b.wakes()
				slices.Sort(woken)

				for _, id := range slices.Compact(woken) {
					build(id)
				}

				if complete < 0 {
					done := 0

					for _, ok := range whole {
						if ok {
							done++
						}
					}

					if done == nodes {
						complete = elapsed
					}
				}

				if read < 0 && b.store.totalCalls() >= nodes {
					unread := 0

					b.s.mu.Lock()
					for _, e := range b.s.entries {
						if e.owes() || e.flight != nil {
							unread++
						}
					}
					b.s.mu.Unlock()

					if unread == 0 {
						read = elapsed
					}
				}

				b.tick.advance(step)
			}

			t.Logf("%d nodes, file %v: the first %d builds served %d whole maps and refused %d; "+
				"every map whole after %s, every World read after %s; %d builds and %d reads in all",
				nodes, withFile, nodes, firstWhole, firstRefused, complete, read, builds, b.store.totalCalls())

			paths := networks * 4

			assert.GreaterOrEqual(t, complete, time.Duration(0), "every node ends with its whole map")
			assert.LessOrEqual(t, read, time.Duration(nodes-types.DefaultRegistryReadBurst)*worldReadPace+2*time.Second)
			assert.Equal(t, nodes, b.store.totalCalls(), "one read a node")

			if withFile {
				assert.Zero(t, firstRefused)
				assert.Equal(t, nodes, firstWhole, "the file's Worlds are served from the first build")
				assert.Equal(t, nodes, builds, "and nothing is built twice")

				return
			}

			assert.LessOrEqual(t, builds, nodes+nodes+2*paths, "a build for each node, each World, and each end of each path")
		})
	}
}

// # A World handed over while a read is in the air
//
// A read of a node begins, and before it is answered the registry hands the
// head a newer World for the node with a registration. The read's answer is
// from before that World: it is not put in its place, and the node is read
// again.
func TestAReadThatBeganBeforeAWorldWasHandedOverDoesNotReplaceIt(t *testing.T) {
	b := newBench(t, gatewayAndTwo()...).hold()
	old := b.store.worlds["2"]

	// The read is answered with the World that stood when it arrived.
	b.store.gate("2")
	b.s.changed(2, 2)
	require.Eventually(t, func() bool { return b.store.callsFor("2") == 1 },
		5*time.Second, time.Millisecond)

	handed := at(old, 3, func(w *registry.World) { w.Filters = nil })
	b.store.give(handed)
	b.s.seed(2, handed)

	b.store.release("2")
	b.s.reads.Wait()

	assert.Equal(t, int64(3), b.revision(2), "the older answer is not held")

	b.run(time.Second)
	assert.Equal(t, 2, b.store.callsFor("2"), "and the node is read again")
	assert.Equal(t, int64(3), b.revision(2))
}

// # No World, and then one
//
// A node that was served a World and is told there is none is asked about
// again by the head itself, and served as soon as the registry has a World for
// it, whether or not an event says so. The same for a World of a shape this
// head cannot enforce. A node the registry has removed is not asked about.
func TestANodeToldThereIsNoWorldIsServedWhenThereIsOne(t *testing.T) {
	unsupported := func(w *registry.World) { w.RendererVersion = 99 }

	for name, tt := range map[string]struct {
		answer  error
		shape   func(*registry.World)
		reasked bool
	}{
		"unknown node":     {answer: registry.ErrUnknownNode, reasked: true},
		"nothing rendered": {answer: registry.ErrNotRendered, reasked: true},
		"an unknown shape": {shape: unsupported, reasked: true},
		"removed":          {answer: registry.ErrRemoved},
	} {
		t.Run(name, func(t *testing.T) {
			b := newBench(t, gatewayAndTwo()...).hold()
			b.s.feedConnected(true)

			good := b.store.worlds["2"]

			if tt.shape != nil {
				b.store.give(at(good, 2, tt.shape))
			} else {
				b.store.fail("2", tt.answer)
			}

			b.s.changed(2, 2)
			b.s.reads.Wait()
			require.Equal(t, 1, b.store.callsFor("2"))
			require.Error(t, b.s.view(2, 0).none, "the node is served nothing")

			// The registry has a World for it again, and names nobody.
			b.wakes()
			b.store.give(at(good, 3))

			b.run(4 * time.Second)
			assert.Equal(t, 1, b.store.callsFor("2"), "not before five seconds")

			b.run(2 * time.Second)

			if !tt.reasked {
				b.run(2 * time.Minute)
				assert.Equal(t, 1, b.store.callsFor("2"), "a removed node is not asked about again")

				return
			}

			assert.Equal(t, 2, b.store.callsFor("2"))
			require.NoError(t, b.s.view(2, 0).none)
			assert.Equal(t, int64(3), b.revision(2))
			assert.Equal(t, []types.NodeID{2, 1}, b.wakes(), "the node, and the node that can see it again")
		})
	}
}

// # An answer with nothing in it
//
// A read that comes back with no document and no error has not said there is
// no World: the node is served as last seen, as for any answer the head cannot
// use, and is not told it has nothing.
func TestAnAnswerWithNoDocumentIsNotAWorldAndNotARefusal(t *testing.T) {
	b := newBench(t, gatewayAndTwo()...).hold()

	b.store.mu.Lock()
	b.store.worlds["2"] = nil
	b.store.mu.Unlock()

	b.s.changed(2, 2)
	b.s.reads.Wait()

	held := b.s.view(2, 0)
	require.NoError(t, held.none, "it is not an answer that there is no World")
	require.ErrorIs(t, held.err, errNoDocument)
	assert.Equal(t, int64(1), revisionOf(held.world), "the node keeps its last World")
	assert.Equal(t, []int64{2, 3}, peerIDs(b.full(1, 2, 3).Peers), "and stays in the maps of the nodes that see it")
}

// # The settings reach the store
//
// What the operator set is what the store runs on: the grace, the audit, and
// the budget. A Config with no budget in it keeps the defaults.
func TestTheStoreRunsOnWhatWasConfigured(t *testing.T) {
	m := newMapper(&types.Config{
		RegistryURL:               "http://127.0.0.1:1",
		RegistryRefusedWorldGrace: 7 * time.Second,
		RegistryAuditInterval:     9 * time.Minute,
		RegistryReadBurst:         5,
		RegistryReadRate:          4,
	}, nil)

	require.NotNil(t, m.worlds)
	assert.Equal(t, 7*time.Second, m.worlds.grace)
	assert.Equal(t, 9*time.Minute, m.worlds.audit)
	assert.Equal(t, 5, m.worlds.burst)
	assert.Equal(t, 250*time.Millisecond, m.worlds.pace)
	assert.Equal(t, 5*250*time.Millisecond, m.worlds.credit, "and the budget starts full")

	never := newMapper(&types.Config{RegistryURL: "http://127.0.0.1:1"}, nil)

	assert.Zero(t, never.worlds.grace, "a grace of zero is never, and is not replaced by the default")
	assert.Equal(t, types.DefaultRegistryReadBurst, never.worlds.burst)
	assert.Equal(t, worldReadPace, never.worlds.pace)

	assert.Nil(t, newMapper(&types.Config{}, nil).worlds, "no registry, no store")
}
