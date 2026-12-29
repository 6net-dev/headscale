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
	"sync/atomic"
	"testing"
	"testing/synctest"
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
// with an error, or, for a nil, by connecting and staying until the head stops
// or the test ends it. It asks in the order the client does: the call waits to
// be admitted, is said to be going out, and is answered.
type scriptedStream struct {
	answers func(attempt int) error

	// admitting is what happens while an attempt waits to be admitted, and
	// during what happens once it has gone out. Nil for nothing.
	admitting func(attempt int)
	during    func(attempt int)

	mu       sync.Mutex
	attempts []time.Time
	end      chan struct{}
}

var (
	// errNothingAnswered is an attempt that got no HTTP status: what a
	// connection refused is to the runner.
	errNothingAnswered = errors.New("dial tcp: connection refused")

	// errEndsAtOnce and errEndsAfterAnEvent have an attempt connect and end,
	// the second with an event, which gives the head a cursor.
	errEndsAtOnce       = errors.New("connects and ends")
	errEndsAfterAnEvent = errors.New("connects, sends an event and ends")
)

// newScriptedStream answers the first attempts as the script says and every
// one after them with a stream that stays.
func newScriptedStream(script ...error) *scriptedStream {
	return streamThat(func(attempt int) error {
		if attempt <= len(script) {
			return script[attempt-1]
		}

		return nil
	})
}

// repeatingStream answers with the script over and over.
func repeatingStream(script ...error) *scriptedStream {
	return streamThat(func(attempt int) error { return script[(attempt-1)%len(script)] })
}

func streamThat(answers func(attempt int) error) *scriptedStream {
	return &scriptedStream{answers: answers, end: make(chan struct{}, 1)}
}

func (s *scriptedStream) Changes(ctx context.Context, _ *int64, h registry.ChangeHandler) error {
	s.mu.Lock()
	s.attempts = append(s.attempts, time.Now())
	attempt := len(s.attempts)
	s.mu.Unlock()

	if s.admitting != nil {
		s.admitting(attempt)
	}

	if h.Asked != nil {
		h.Asked()
	}

	if s.during != nil {
		s.during(attempt)
	}

	answer := s.answers(attempt)

	stays := answer == nil
	if !stays && !errors.Is(answer, errEndsAtOnce) && !errors.Is(answer, errEndsAfterAnEvent) {
		return answer
	}

	err := h.Connected()
	if err != nil {
		return err
	}

	if errors.Is(answer, errEndsAfterAnEvent) {
		return h.Changed(registry.Change{Seq: int64(attempt)})
	}

	if !stays {
		return nil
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

// answer says, as the cache does, that the registry answered a read: nothing
// with the stream up, and one signal however many are answered.
func (f *fakeWorldCache) answer() {
	f.mu.Lock()
	defer f.mu.Unlock()

	if f.up {
		return
	}

	select {
	case f.answered <- struct{}{}:
	default:
	}
}

// scriptedRunner is a runner on a scripted stream, with a delay and the most it
// grows to. It is for a test on a fake clock, and does not write its file as it
// goes.
func scriptedRunner(t *testing.T, stream changeStream, cache *fakeWorldCache, delay, most time.Duration) *registryRunner {
	t.Helper()

	runner := newRegistryRunner(stream, cache, filepath.Join(t.TempDir(), "cache.json"))
	runner.backoff = delay
	runner.backoffMax = most
	runner.saveEvery = 1000 * time.Hour

	return runner
}

// pass lets time go by on the fake clock of the bubble it is called in.
func pass(d time.Duration) {
	time.Sleep(d) //nolint:forbidigo // the clock is synctest's: nothing is waited for, and how long goes by is what is tested
}

// stays is that the stream is not asked for again in twice the time an early
// attempt is made in, whatever happens meanwhile.
func stays(t *testing.T, stream *scriptedStream, at int, meanwhile ...func()) {
	t.Helper()

	for range 200 {
		for _, do := range meanwhile {
			do()
		}

		pass(2 * registryEarlySpread / 200)
	}

	assert.Equal(t, at, stream.asked())
}

// An attempt is not refused, and the next is an hour off. A read is answered,
// and the stream is asked for within a second.
func TestRunnerAsksForTheStreamAgainWhenAReadIsAnswered(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logs := followLogs(t)
		stream := newScriptedStream(errNothingAnswered)
		cache := newFakeWorldCache()

		run(t, scriptedRunner(t, stream, cache, time.Hour, time.Hour))

		waitFor(t, "the first attempt", func() bool { return stream.asked() == 1 })
		stays(t, stream, 1)

		cache.answer()

		waitFor(t, "the early attempt", func() bool { return stream.asked() == 2 })
		assert.Contains(t, logs.String(), "asking for the change stream again before the delay has run")
	})
}

// The registry is away for longer than the first delay. The early attempt is
// there until an answer uses it: attempts that go by with no read answered do
// not.
func TestRunnerKeepsTheEarlyAttemptUntilAReadIsAnswered(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		stream := newScriptedStream(errNothingAnswered, errNothingAnswered)
		cache := newFakeWorldCache()

		run(t, scriptedRunner(t, stream, cache, 4*time.Second, time.Hour))

		pass(4*time.Second + time.Millisecond)
		synctest.Wait()
		require.Equal(t, 2, stream.asked(), "the first delay has run, and no read was answered")

		answeredAt := time.Now()

		cache.answer()
		waitFor(t, "the early attempt", func() bool { return stream.asked() == 3 })
		assert.LessOrEqual(t, stream.askedAt(3).Sub(answeredAt), registryEarlySpread)
	})
}

// A refused attempt is followed when its delay has run and not before, however
// many reads are answered, and so is one this head did not make. The delay is
// under [registryRefusedAfter], so that it is waited in one piece.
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
			synctest.Test(t, func(t *testing.T) {
				stream := newScriptedStream(err)
				cache := newFakeWorldCache()

				run(t, scriptedRunner(t, stream, cache, registryRefusedAfter/2, time.Hour))

				waitFor(t, "the first attempt", func() bool { return stream.asked() == 1 })
				stays(t, stream, 1, cache.answer)
			})
		})
	}
}

// One attempt in an outage is early. When it is not answered either, the delay
// stands whatever reads are answered.
func TestRunnerAsksEarlyOnceInAnOutage(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		stream := newScriptedStream(errNothingAnswered, errNothingAnswered)
		cache := newFakeWorldCache()

		// The most the delay grows to has passed by the time the early
		// attempt ends, so that it is the outage that holds here.
		stream.during = func(attempt int) {
			if attempt == 2 {
				pass(2 * time.Hour)
			}
		}

		run(t, scriptedRunner(t, stream, cache, time.Hour, time.Hour))

		waitFor(t, "the first attempt", func() bool { return stream.asked() == 1 })
		cache.answer()
		waitFor(t, "the early attempt", func() bool { return stream.asked() == 2 })
		pass(2 * time.Hour)

		stays(t, stream, 2, cache.answer)
	})
}

// A read answered before the stream's request could go out does not cut the
// delay that follows: not one from before the attempt, and not one from while
// the request waited to be admitted.
func TestRunnerTakesNoAnswerFromBeforeTheAttempt(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		stream := newScriptedStream(errNothingAnswered)
		cache := newFakeWorldCache()

		stream.admitting = func(int) { cache.answer() }

		run(t, scriptedRunner(t, stream, cache, time.Hour, time.Hour))

		waitFor(t, "the first attempt", func() bool { return stream.asked() == 1 })
		stays(t, stream, 1)
	})
}

// A read answered while the stream's request is out counts when the request
// comes to nothing.
func TestRunnerTakesAnAnswerFromDuringTheAttempt(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		stream := newScriptedStream(errNothingAnswered)
		cache := newFakeWorldCache()

		stream.during = func(attempt int) {
			if attempt == 1 {
				cache.answer()
				pass(10 * time.Second)
			}
		}

		run(t, scriptedRunner(t, stream, cache, time.Hour, time.Hour))

		pass(10*time.Second + registryEarlySpread + time.Millisecond)
		synctest.Wait()
		assert.Equal(t, 2, stream.asked())
	})
}

// Once the stream has connected the outage is over, and the next has its own
// early attempt, if the most the delay grows to has passed since the last.
func TestRunnerAsksEarlyAgainInTheNextOutage(t *testing.T) {
	const most = time.Minute

	for name, up := range map[string]time.Duration{"after the most": 2 * most, "before the most": 10 * time.Second} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				stream := newScriptedStream(errNothingAnswered, nil, errNothingAnswered)
				cache := newFakeWorldCache()

				run(t, scriptedRunner(t, stream, cache, 20*time.Second, most))

				waitFor(t, "the first attempt", func() bool { return stream.asked() == 1 })
				cache.answer()
				waitFor(t, "the first outage's early attempt", func() bool { return stream.asked() == 2 })

				// A stream that had connected is asked for again when
				// the delay has run, answers or no answers.
				pass(up)

				stream.end <- struct{}{}

				stays(t, stream, 2, cache.answer)
				pass(20 * time.Second)
				synctest.Wait()
				require.Equal(t, 3, stream.asked())

				if up < most {
					stays(t, stream, 3, cache.answer)

					return
				}

				cache.answer()
				waitFor(t, "the second outage's early attempt", func() bool { return stream.asked() == 4 })
			})
		})
	}
}

// The delay after an early attempt is doubled from the one that was cut, as it
// would have been had that one run: not the same again, and not the first.
func TestRunnerGoesOnDoublingTheDelayAfterAnEarlyAttempt(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		stream := repeatingStream(errNothingAnswered)
		cache := newFakeWorldCache()

		run(t, scriptedRunner(t, stream, cache, 8*time.Second, 100*time.Second))

		waitFor(t, "the first attempt", func() bool { return stream.asked() == 1 })
		cache.answer()
		pass(10 * time.Minute)
		synctest.Wait()

		require.GreaterOrEqual(t, stream.asked(), 6)
		assert.Less(t, stream.askedAt(2).Sub(stream.askedAt(1)), 4*time.Second, "the early attempt")

		// Half of each delay is always waited.
		for i, delay := range []time.Duration{16 * time.Second, 32 * time.Second, 64 * time.Second, 100 * time.Second} {
			waited := stream.askedAt(i + 3).Sub(stream.askedAt(i + 2))
			assert.GreaterOrEqual(t, waited, delay/2)
			assert.LessOrEqual(t, waited, delay)
		}
	})
}

// An early attempt is held back for a time of its own, up to a second, and is
// never later than the delay it cuts would have had it.
func TestRunnerSpreadsEarlyAttempts(t *testing.T) {
	early := func(t *testing.T, delay time.Duration) time.Duration {
		t.Helper()

		stream := newScriptedStream(errNothingAnswered)
		cache := newFakeWorldCache()

		var answeredAt time.Time

		stream.during = func(attempt int) {
			if attempt == 1 {
				cache.answer()

				answeredAt = time.Now()
			}
		}

		run(t, scriptedRunner(t, stream, cache, delay, delay))
		pass(max(delay, registryEarlySpread) + time.Millisecond)
		synctest.Wait()
		require.Equal(t, 2, stream.asked())

		return stream.askedAt(2).Sub(answeredAt)
	}

	synctest.Test(t, func(t *testing.T) {
		waits := map[time.Duration]bool{}

		for range 20 {
			wait := early(t, 10*time.Second)
			waits[wait] = true

			assert.Positive(t, wait)
			assert.LessOrEqual(t, wait, registryEarlySpread)
			assert.LessOrEqual(t, early(t, 100*time.Millisecond), 100*time.Millisecond)
		}

		assert.Greater(t, len(waits), 1, "two heads do not wait the same")
	})
}

// # The bound
//
// Whatever the registry does, at most one delay is cut in each backoffMax, and
// every other is as long as it would have been. Here a read is answered eight
// times a second for an hour, against registries that end every attempt.
func TestRunnerCutsOneDelayInEachBackoffMax(t *testing.T) {
	const (
		delay  = registryReconnectDelay
		most   = registryReconnectMax
		window = time.Hour
	)

	behind := &registry.BehindHorizonError{}

	for name, tt := range map[string]struct {
		script []error

		// inFlight is how long a read is out before it is answered.
		inFlight time.Duration
	}{
		"never answered":                    {script: []error{errNothingAnswered}},
		"ends at once":                      {script: []error{errEndsAtOnce}},
		"ends, then not answered":           {script: []error{errEndsAtOnce, errNothingAnswered}},
		"the same, with reads in flight":    {script: []error{errEndsAtOnce, errNothingAnswered}, inFlight: time.Second},
		"ends, then not answered twice":     {script: []error{errEndsAtOnce, errNothingAnswered, errNothingAnswered}},
		"an event, a 410, not answered":     {script: []error{errEndsAfterAnEvent, behind, errNothingAnswered}},
		"refused and not answered by turns": {script: []error{registry.ErrRateLimited, errNothingAnswered}},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				stream := repeatingStream(tt.script...)
				cache := newFakeWorldCache()

				run(t, scriptedRunner(t, stream, cache, delay, most))

				for end := time.Now().Add(window); time.Now().Before(end); pass(125 * time.Millisecond) {
					go func() {
						pass(tt.inFlight)
						cache.answer()
					}()
				}

				// The last reads are answered.
				pass(tt.inFlight)
				synctest.Wait()

				var (
					wait   = delay
					cutAt  time.Time
					cursor bool
				)

				for attempt := 1; attempt < stream.asked(); attempt++ {
					answer := stream.answers(attempt)

					if errors.Is(answer, errEndsAtOnce) || errors.Is(answer, errEndsAfterAnEvent) {
						wait = delay
					}

					cursor = cursor || errors.Is(answer, errEndsAfterAnEvent)

					// A cursor that is refused is dropped, and
					// the stream asked for without it at once.
					if errors.Is(answer, registry.ErrBehindHorizon) && cursor {
						cursor = false

						continue
					}

					next := stream.askedAt(attempt + 1)
					if next.Sub(stream.askedAt(attempt)) < wait/2 {
						require.ErrorIs(t, answer, errNothingAnswered)

						if !cutAt.IsZero() {
							assert.GreaterOrEqual(t, next.Sub(cutAt), most, "attempt %d", attempt+1)
						}

						cutAt = next
					}

					wait = min(2*wait, most)
				}
			})
		})
	}
}

// # The head wires itself
//
// The reads are the head's own, of a registry that drops the first request for
// the stream and gives the second. With an hour's delay, the second is made
// only if the answer to a read reaches the runner.
func TestTheHeadAsksForTheStreamAgainWhenItsOwnReadIsAnswered(t *testing.T) {
	var asked atomic.Int64

	app := sweepApp(t, func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasSuffix(r.URL.Path, "/changes") {
			fmt.Fprint(w, `{"renderer_version":1,"revision":7,"head_node_id":"3"}`)

			return
		}

		if asked.Add(1) == 1 {
			// Nothing is written: the client sees the connection close.
			panic(http.ErrAbortHandler)
		}

		w.WriteHeader(http.StatusOK)
		_ = http.NewResponseController(w).Flush()

		<-r.Context().Done()
	})
	app.cfg.RegistryCachePath = filepath.Join(t.TempDir(), "cache.json")

	runner := app.followRegistry()
	app.state.SetRegistryHook(nil)

	runner.backoff = time.Hour
	runner.backoffMax = time.Hour
	run(t, runner)

	waitFor(t, "the first request", func() bool { return asked.Load() == 1 })

	app.mapBatcher.WorldChanged(3, 7)

	waitFor(t, "the early request", func() bool { return asked.Load() == 2 })
}
