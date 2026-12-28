package hscontrol

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/juanfont/headscale/hscontrol/mapper"
	"github.com/juanfont/headscale/hscontrol/registry"
	"github.com/juanfont/headscale/hscontrol/types"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/rs/zerolog"
	"github.com/rs/zerolog/log"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// lockedLogs captures the log of a runner that is running while the test reads.
type lockedLogs struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (l *lockedLogs) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()

	return l.buf.Write(p)
}

func (l *lockedLogs) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()

	return l.buf.String()
}

func followLogs(t *testing.T) *lockedLogs {
	t.Helper()

	logs := &lockedLogs{}
	previous := log.Logger
	previousLevel := zerolog.GlobalLevel()

	log.Logger = zerolog.New(logs)

	zerolog.SetGlobalLevel(zerolog.TraceLevel)

	t.Cleanup(func() {
		log.Logger = previous

		zerolog.SetGlobalLevel(previousLevel)
	})

	return logs
}

// land sets the World the cache holds for node 3 and says the file is out of
// date, as a read landing does.
func (f *fakeWorldCache) land(revision int64) {
	world := cachedWorld("3")
	world.Revision = revision

	f.mu.Lock()
	f.worlds[3] = world
	f.mu.Unlock()

	select {
	case f.unsaved <- struct{}{}:
	default:
	}
}

func fileHolds(path string, revision int64) func() bool {
	return func() bool {
		cache, err := loadRegistryCache(path)
		if err != nil {
			return false
		}

		world := cache.worldsByNodeID()[3]

		return world != nil && world.Revision == revision
	}
}

// A read that lands is written to the file though no event follows it. An
// event writes the node's last World with the mark that it is owed a read; if
// the read's answer were not written too, a head restarted before the next
// event would start on the World the read had already replaced.
//
// The stream here connects once and stays connected, saying nothing: a
// connect writes the file too, and a stream that kept reconnecting would
// write it whether or not the landed read did.
func TestRunnerWritesTheFileWhenAReadLands(t *testing.T) {
	for name, throttle := range map[string]time.Duration{"at once": 0, "inside the throttle": 300 * time.Millisecond} {
		t.Run(name, func(t *testing.T) {
			gentility := newFakeGentility(nil)
			server := serve(t, gentility)
			path := filepath.Join(t.TempDir(), "cache.json")

			cache := newFakeWorldCache()
			cache.land(7)

			runner := newRegistryRunner(
				registry.New(server.URL, "secret", registry.WithIdleTimeout(time.Minute)),
				cache,
				path,
			)
			runner.saveEvery = throttle
			run(t, runner)

			waitFor(t, "the first write", fileHolds(path, 7))
			waitFor(t, "the stream to connect", func() bool { return len(gentility.sinces()) == 1 })

			// Nothing arrives on the stream from here on.
			cache.land(8)

			waitFor(t, "the landed read to reach the file", fileHolds(path, 8))

			cache.land(9)

			waitFor(t, "the next landed read to reach the file", fileHolds(path, 9))
			assert.Len(t, gentility.sinces(), 1, "and the stream never connected again")
		})
	}
}

// The file is written as the runner stops, whatever the throttle says: the
// next thing to happen is a restart.
func TestRunnerWritesTheFileAsItStops(t *testing.T) {
	gentility := newFakeGentility(nil)
	server := serve(t, gentility)
	path := filepath.Join(t.TempDir(), "cache.json")

	cache := newFakeWorldCache()
	cache.land(7)

	runner, _ := testRunner(t, server, cache, path)
	runner.saveEvery = time.Hour
	runner.restore()

	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})

	go func() {
		defer close(done)

		runner.run(ctx)
	}()

	waitFor(t, "the first write", fileHolds(path, 7))

	// Changed, and not said: nothing but stopping writes it.
	world := cachedWorld("3")
	world.Revision = 9

	cache.mu.Lock()
	cache.worlds[3] = world
	cache.mu.Unlock()

	cancel()
	<-done

	assert.True(t, fileHolds(path, 9)())
}

func refused(status int) func(http.ResponseWriter, func()) {
	return func(w http.ResponseWriter, _ func()) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
	}
}

// The registry refuses the stream. A head with no stream is told of no
// change, so it says so at Error once that has lasted, and again for as long
// as it does; and the gauge says how long the stream has been gone. When the
// stream is given the gauge is zero again.
func TestRunnerSaysWhenTheRegistryRefusesTheStream(t *testing.T) {
	for name, status := range map[string]int{"429": http.StatusTooManyRequests, "503": http.StatusServiceUnavailable} {
		t.Run(name, func(t *testing.T) {
			logs := followLogs(t)

			script := make([]func(http.ResponseWriter, func()), 0, 41)
			for range 40 {
				script = append(script, refused(status))
			}

			script = append(script, nil)

			gentility := newFakeGentility(script...)
			server := serve(t, gentility)

			runner, _ := testRunner(t, server, newFakeWorldCache(), filepath.Join(t.TempDir(), "cache.json"))
			runner.refusedAfter = 60 * time.Millisecond
			runner.refusedEvery = 40 * time.Millisecond
			run(t, runner)

			said := func() int { return strings.Count(logs.String(), "the registry is refusing the change stream") }

			waitFor(t, "the refusal to be said twice", func() bool { return said() >= 2 })
			assert.Positive(t, testutil.ToFloat64(registryFeedDown), "the stream has been gone for some time")
			assert.GreaterOrEqual(t, strings.Count(logs.String(), `"level":"error"`), 2)

			waitFor(t, "the stream to be given", func() bool {
				return strings.Contains(logs.String(), "the registry gave the change stream again")
			})
			assert.Zero(t, testutil.ToFloat64(registryFeedDown))
		})
	}
}

// A registry that is away is not refusing: nothing answered. The stream's own
// warning covers it, and the Error line is not written.
func TestRunnerDoesNotCallARegistryThatIsAwayARefusal(t *testing.T) {
	logs := followLogs(t)

	server := serve(t, newFakeGentility())
	url := server.URL
	server.Close()

	runner := newRegistryRunner(
		registry.New(url, "secret", registry.WithIdleTimeout(150*time.Millisecond)),
		newFakeWorldCache(),
		filepath.Join(t.TempDir(), "cache.json"),
	)
	runner.backoff = 5 * time.Millisecond
	runner.backoffMax = 20 * time.Millisecond
	runner.saveEvery = 0
	runner.refusedAfter = 20 * time.Millisecond
	runner.refusedEvery = 20 * time.Millisecond
	run(t, runner)

	waitFor(t, "several attempts", func() bool {
		return strings.Count(logs.String(), "registry change stream failed") >= 5
	})

	assert.NotContains(t, logs.String(), "the registry is refusing the change stream")
	assert.Positive(t, testutil.ToFloat64(registryFeedDown), "the gauge still says the stream is gone")
}

// When the stream connects the cache is told which nodes the head has, so that
// what it holds about ids the head has no node for is dropped.
func TestRunnerTellsTheCacheWhichNodesTheHeadHas(t *testing.T) {
	gentility := newFakeGentility(nil)
	server := serve(t, gentility)

	cache := newFakeWorldCache()
	runner, _ := testRunner(t, server, cache, filepath.Join(t.TempDir(), "cache.json"))
	runner.nodes = func() []types.NodeID { return []types.NodeID{3, 4} }
	run(t, runner)

	waitFor(t, "the cache to be told", func() bool {
		cache.mu.Lock()
		defer cache.mu.Unlock()

		return len(cache.kept) == 2
	})

	cache.mu.Lock()
	defer cache.mu.Unlock()

	assert.Equal(t, []types.NodeID{3, 4}, cache.kept)
}

// What the file says of the nodes the registry was refusing reaches the cache
// at boot, so that a restart does not start the grace again: how much was
// counted against each, the refused reads time may still be running on from,
// and when all of it was written down.
func TestRunnerHandsTheCacheWhatWasRefusedAndClosed(t *testing.T) {
	path := filepath.Join(t.TempDir(), "cache.json")
	last := time.Date(2026, 12, 29, 1, 2, 3, 0, time.UTC)

	require.NoError(t, os.WriteFile(path, []byte(`{"cursor":41,"sweep_owed":false,`+
		`"worlds":{"3":{"renderer_version":1,"revision":7,"head_node_id":"3"}},`+
		`"changed":{"3":8,"4":0},`+
		`"refused":{"3":{"counted_ms":31500,"last":"2026-12-29T01:02:03Z"},"4":{"counted_ms":2000}},`+
		`"refused_last":"2026-12-29T01:02:04Z","refused_as_of":"2026-12-29T01:02:05Z","closed":["3"]}`), 0o600))

	cache := newFakeWorldCache()
	runner := newRegistryRunner(nil, cache, path)
	runner.restore()

	assert.Equal(t, map[types.NodeID]int64{3: 8, 4: 0}, cache.loadedMarks.Changed)
	assert.Equal(t, map[types.NodeID]mapper.WorldRefusal{
		3: {Counted: 31500 * time.Millisecond, Last: last},
		4: {Counted: 2 * time.Second},
	}, cache.loadedMarks.Refused)
	assert.Equal(t, last.Add(time.Second), cache.loadedMarks.Refusing)
	assert.Equal(t, last.Add(2*time.Second), cache.loadedMarks.At)
	assert.Equal(t, []types.NodeID{3}, cache.loadedMarks.Closed)
}

// # An event that names no node
//
// The registry can render a World for a node that has not registered on this
// head, and the event for it carries no head node id. There is no node here
// for it to be about: it is passed over. The cursor moves past it, the cache
// is told nothing, nothing is deleted, and no sweep is owed for it, which a
// stream of such events would otherwise make a sweep each.
func TestRunnerPassesOverAnEventThatNamesNoNode(t *testing.T) {
	for _, kind := range []string{"", "world", "removed"} {
		t.Run("kind "+kind, func(t *testing.T) {
			cache := newFakeWorldCache()
			path := filepath.Join(t.TempDir(), "cache.json")
			runner := newRegistryRunner(nil, cache, path)

			deleted := false
			runner.remove = func(types.NodeID) error {
				deleted = true

				return nil
			}

			require.NoError(t, runner.apply(registry.Change{Kind: kind, Seq: 12, WorldRevision: 8}))
			require.Empty(t, cache.taken(), "the cache is told nothing")
			require.False(t, deleted)
			require.Equal(t, int64(12), *runner.cursor)

			data, err := os.ReadFile(path)
			require.NoError(t, err)

			var saved map[string]any
			require.NoError(t, json.Unmarshal(data, &saved))
			require.InDelta(t, 12, saved["cursor"], 0)
			require.Equal(t, false, saved["sweep_owed"])
		})
	}
}

// The same on the wire, where the id is a JSON null: the event after it is
// applied, and the next connection resumes from past both.
func TestRunnerReadsOnPastAnEventWithANullNodeID(t *testing.T) {
	gentility := newFakeGentility(func(w http.ResponseWriter, flush func()) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)

		fmt.Fprint(w, "id: 41\ndata: {\"seq\":41,\"head_node_id\":null,\"world_revision\":3}\n\n")
		fmt.Fprint(w, "id: 42\ndata: {\"seq\":42,\"head_node_id\":\"7\",\"world_revision\":2}\n\n")
		flush()
	}, nil)
	server := serve(t, gentility)

	path := filepath.Join(t.TempDir(), "cache.json")
	cache := newFakeWorldCache()
	cache.settled = true

	runner, changes := testRunner(t, server, cache, path)
	run(t, runner)

	select {
	case got := <-changes:
		require.Equal(t, worldChange{7, 2}, got)
	case <-time.After(5 * time.Second):
		t.Fatal("the event after the one with no node was never applied")
	}

	waitFor(t, "the second connection", func() bool { return len(gentility.sinces()) >= 2 })
	require.Equal(t, "42", gentility.sinces()[1])

	data, err := os.ReadFile(path)
	require.NoError(t, err)

	var saved map[string]any
	require.NoError(t, json.Unmarshal(data, &saved))
	require.Equal(t, false, saved["sweep_owed"], "no sweep is owed for an event that names no node")
}

// # The stream says the registry is there
//
// Every line the stream delivers is passed to the cache, a heartbeat like any
// other: it is how the head knows the registry is there when something else
// answers its reads.
func TestRunnerTellsTheCacheOfEveryLineOfTheStream(t *testing.T) {
	gentility := newFakeGentility(func(w http.ResponseWriter, flush func()) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)

		fmt.Fprint(w, ": keepalive\n\n")
		flush()
	}, nil)
	server := serve(t, gentility)

	cache := newFakeWorldCache()
	runner, _ := testRunner(t, server, cache, filepath.Join(t.TempDir(), "cache.json"))
	run(t, runner)

	waitFor(t, "the heartbeat to be passed on", func() bool {
		cache.mu.Lock()
		defer cache.mu.Unlock()

		return cache.lines > 0
	})
}

// # The head's calls are counted where the head wires itself
//
// A head that serves counts every call it makes of the registry against one
// budget. Here the budget holds one call and earns one a second: with that one
// spent, a registration waits for the next before it is recorded, and so does
// the change stream's request.
func TestTheHeadCountsItsRegistrationsAndItsStreamAgainstTheBudget(t *testing.T) {
	app, _ := registryApp(t)

	app.cfg.RegistryReadBurst = 1
	app.cfg.RegistryReadRate = 1

	app.mapBatcher = mapper.NewBatcherAndMapper(app.cfg, app.state)
	app.mapBatcher.Start()
	t.Cleanup(app.mapBatcher.Close)

	runner := app.followRegistry()

	// The budget is spent, and what is measured is from there: it earns by
	// the clock from when it was last spent.
	require.NoError(t, app.mapBatcher.AdmitRegistryCall(t.Context()), "the one call the budget holds")

	began := time.Now()

	enrol(t, app, "counted")
	assert.GreaterOrEqual(t, time.Since(began), 950*time.Millisecond,
		"the registration waited for the budget to earn a call")

	// Spent again, however long the registration took.
	require.NoError(t, app.mapBatcher.AdmitRegistryCall(t.Context()))

	began = time.Now()

	// The stand-in registry has no change stream, so the request is
	// refused; what is measured is that it was not sent before its turn.
	err := runner.stream.Changes(t.Context(), nil, registry.ChangeHandler{})
	require.Error(t, err)
	require.NotErrorIs(t, err, registry.ErrBusy)
	assert.GreaterOrEqual(t, time.Since(began), 950*time.Millisecond,
		"the stream's request waited for the budget to earn another")
}

// # A removed event deletes the node
//
// The runner the head wires for itself deletes a node when the stream says
// the registry has removed it, and knows which nodes the head has.
func TestTheHeadDeletesANodeTheStreamSaysIsRemoved(t *testing.T) {
	app := sweepApp(t, func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
	})
	app.cfg.RegistryCachePath = filepath.Join(t.TempDir(), "cache.json")

	node := registeredRemovalNode(t, app)
	other := registeredRemovalNode(t, app)

	runner := app.followRegistry()

	require.NotNil(t, runner.nodes)
	assert.ElementsMatch(t, []types.NodeID{node.ID(), other.ID()}, runner.nodes())

	require.NoError(t, runner.apply(registry.Change{
		Kind: "removed", Seq: 5, HeadNodeID: registry.NodeID(node.ID().Uint64()),
	}))

	_, present := app.state.GetNodeByID(node.ID())
	assert.False(t, present, "the removed node is deleted")

	_, present = app.state.GetNodeByID(other.ID())
	assert.True(t, present, "and no other")

	assert.Equal(t, int64(5), *runner.cursor)
}

// scriptedStream is a change stream that ends each attempt as it is told to:
// with an error at once, or, for a nil, by connecting and staying until the
// head stops or the test ends it.
type scriptedStream struct {
	mu       sync.Mutex
	script   []error
	attempts []time.Time
	end      chan struct{}
}

func newScriptedStream(script ...error) *scriptedStream {
	return &scriptedStream{script: script, end: make(chan struct{}, 1)}
}

func (s *scriptedStream) Changes(ctx context.Context, _ *int64, h registry.ChangeHandler) error {
	s.mu.Lock()
	attempt := len(s.attempts)
	s.attempts = append(s.attempts, time.Now())

	var err error
	if attempt < len(s.script) {
		err = s.script[attempt]
	}
	s.mu.Unlock()

	if err != nil {
		return err
	}

	err = h.Connected()
	if err != nil {
		return err
	}

	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-s.end:
		return io.ErrUnexpectedEOF
	}
}

func (s *scriptedStream) asked() int {
	s.mu.Lock()
	defer s.mu.Unlock()

	return len(s.attempts)
}

func (s *scriptedStream) askedAt(attempt int) time.Time {
	s.mu.Lock()
	defer s.mu.Unlock()

	return s.attempts[attempt-1]
}

// errNothingAnswered is an attempt at the stream that met nothing: what a
// connection refused is to the runner.
var errNothingAnswered = errors.New("dial tcp: connection refused")

// answer says, as the cache does, that the registry answered a read.
func (f *fakeWorldCache) answer() {
	select {
	case f.answered <- struct{}{}:
	default:
	}
}

// slowRunner is a runner whose reconnect delay no test waits out: a second
// attempt can only be the one that does not wait.
func slowRunner(t *testing.T, stream changeStream, cache *fakeWorldCache) *registryRunner {
	t.Helper()

	runner := newRegistryRunner(stream, cache, filepath.Join(t.TempDir(), "cache.json"))
	runner.backoff = time.Hour
	runner.backoffMax = time.Hour
	runner.saveEvery = 0

	return runner
}

// stays is that the stream is not asked for again in a while a cut wait would
// have ended well inside, whatever happens meanwhile.
func stays(t *testing.T, stream *scriptedStream, at int, meanwhile ...func()) {
	t.Helper()

	assert.Never(t, func() bool {
		for _, do := range meanwhile {
			do()
		}

		return stream.asked() != at
	}, 300*time.Millisecond, 10*time.Millisecond)
}

// The registry was away: the stream's attempt met nothing, and the next is an
// hour off. A read is answered, so the registry is back, and the stream is
// asked for at once.
func TestRunnerAsksForTheStreamAgainWhenAReadIsAnswered(t *testing.T) {
	logs := followLogs(t)
	stream := newScriptedStream(errNothingAnswered, nil)
	cache := newFakeWorldCache()

	run(t, slowRunner(t, stream, cache))

	waitFor(t, "the first attempt", func() bool { return stream.asked() == 1 })
	stays(t, stream, 1)

	cache.answer()

	waitFor(t, "the attempt that does not wait", func() bool { return stream.asked() == 2 })
	waitFor(t, "it to be said", func() bool {
		return strings.Contains(logs.String(), "asking for the change stream again without waiting")
	})
}

// A registry that answered the attempt, with a refusal, is there and has said
// no. However many reads it answers, the stream is asked for when the delay
// has run and not before: otherwise the head would ask for the stream as
// often as it reads. The same when it was this head that declined to ask.
func TestRunnerWaitsOutTheDelayWhenTheStreamWasRefused(t *testing.T) {
	for name, err := range map[string]error{
		"429":                     registry.ErrRateLimited,
		"503":                     &registry.StatusError{Status: http.StatusServiceUnavailable},
		"401":                     registry.ErrUnauthorized,
		"410 with no cursor sent": &registry.BehindHorizonError{},
		"422":                     registry.ErrInvalidRequest,
		"the head's budget spent": registry.ErrBusy,
	} {
		t.Run(name, func(t *testing.T) {
			stream := newScriptedStream(err, nil)
			cache := newFakeWorldCache()

			run(t, slowRunner(t, stream, cache))

			waitFor(t, "the first attempt", func() bool { return stream.asked() == 1 })

			stays(t, stream, 1, cache.answer)
		})
	}
}

// One attempt in an outage does not wait. It meets nothing either, and from
// there the delay stands whatever is answered: a registry that answers reads
// and gives no stream is asked for the stream once, not once a read.
func TestRunnerAsksEarlyOnceInAnOutage(t *testing.T) {
	stream := newScriptedStream(errNothingAnswered, errNothingAnswered, nil)
	cache := newFakeWorldCache()

	run(t, slowRunner(t, stream, cache))

	waitFor(t, "the first attempt", func() bool { return stream.asked() == 1 })
	cache.answer()
	waitFor(t, "the attempt that does not wait", func() bool { return stream.asked() == 2 })

	stays(t, stream, 2, cache.answer)
}

// A read answered before the attempt says nothing about what the attempt
// met: it does not cut the wait that follows.
func TestRunnerTakesNoAnswerFromBeforeTheAttempt(t *testing.T) {
	stream := newScriptedStream(errNothingAnswered, nil)
	cache := newFakeWorldCache()
	cache.answer()

	run(t, slowRunner(t, stream, cache))

	waitFor(t, "the first attempt", func() bool { return stream.asked() == 1 })
	stays(t, stream, 1)
}

// Once the stream has connected the outage is over, and the next one has its
// own attempt that does not wait. The delay here is two seconds, of which at
// least one is waited, so an attempt inside half a second of the answer is
// the early one.
func TestRunnerAsksEarlyAgainInTheNextOutage(t *testing.T) {
	stream := newScriptedStream(errNothingAnswered, nil, errNothingAnswered, nil)
	cache := newFakeWorldCache()

	runner := slowRunner(t, stream, cache)
	runner.backoff = 2 * time.Second
	runner.backoffMax = time.Hour
	run(t, runner)

	waitFor(t, "the first attempt", func() bool { return stream.asked() == 1 })
	cache.answer()
	waitFor(t, "the first outage's early attempt", func() bool { return stream.asked() == 2 })
	assert.Less(t, stream.askedAt(2).Sub(stream.askedAt(1)), 900*time.Millisecond)

	// The stream ends. It had connected, so the registry was there a
	// moment ago and the short delay is waited out, reads answered or not.
	// The attempt after it meets nothing: a second outage.
	stream.end <- struct{}{}

	stays(t, stream, 2, cache.answer)
	waitFor(t, "the attempt after the delay", func() bool { return stream.asked() == 3 })
	assert.GreaterOrEqual(t, stream.askedAt(3).Sub(stream.askedAt(2)), 900*time.Millisecond,
		"a stream that had connected is asked for again after the delay, answers or no answers")

	answeredAt := time.Now()

	cache.answer()
	waitFor(t, "the second outage's early attempt", func() bool { return stream.asked() == 4 })
	assert.Less(t, stream.askedAt(4).Sub(answeredAt), 900*time.Millisecond)
}
