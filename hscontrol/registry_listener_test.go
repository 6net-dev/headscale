package hscontrol

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/juanfont/headscale/hscontrol/mapper"
	"github.com/juanfont/headscale/hscontrol/registry"
	"github.com/juanfont/headscale/hscontrol/types"
	"github.com/rs/zerolog"
	"github.com/rs/zerolog/log"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
	"tailscale.com/tailcfg"
	"tailscale.com/types/key"
)

var errTestRegistryDelete = errors.New("delete failed")

func TestRemovedEventDoesNotBecomeAWorldUpdate(t *testing.T) {
	cache := newFakeWorldCache()
	gentility := newFakeGentility(func(w http.ResponseWriter, flush func()) {
		w.Header().Set("Content-Type", "text/event-stream")
		fmt.Fprint(w, "data: {\"seq\":12,\"head_node_id\":\"3\",\"world_revision\":8,\"kind\":\"removed\"}\n\n")
		flush()
	})
	server := serve(t, gentility)
	runner, changes := testRunner(t, server, cache, filepath.Join(t.TempDir(), "cache.json"))
	// Decode the exact server shape; an old reader must not be mistaken for
	// a reader that can deregister a node simply because it accepts the JSON.
	var event registry.Change
	require.NoError(t, json.Unmarshal([]byte(`{"seq":12,"head_node_id":"3","world_revision":8,"kind":"removed"}`), &event))
	run(t, runner)

	select {
	case change := <-changes:
		t.Fatalf("removal was treated as an ordinary World update: %v", change)
	case <-time.After(100 * time.Millisecond):
	}
}

func TestRunnerResumesRemovalAndClosesRegisteredNode(t *testing.T) {
	app := createTestApp(t)
	node := registeredRemovalNode(t, app)
	stopped := make(chan struct{})

	var once sync.Once

	require.NoError(t, app.mapBatcher.AddNode(node.ID(), make(chan *tailcfg.MapResponse, 16), 100,
		func() { once.Do(func() { close(stopped) }) }))

	gentility := newFakeGentility(func(w http.ResponseWriter, flush func()) {
		w.Header().Set("Content-Type", "text/event-stream")
		fmt.Fprintf(w, "data: {\"seq\":12,\"head_node_id\":%q,\"world_revision\":8,\"kind\":\"removed\"}\n\n", registry.NodeID(node.ID().Uint64()))
		flush()
	})
	server := serve(t, gentility)
	cache := newFakeWorldCache()
	path := filepath.Join(t.TempDir(), "cache.json")
	cursor := int64(11)
	require.NoError(t, saveRegistryCache(path, registryCache{Cursor: &cursor}))
	runner, _ := testRunner(t, server, cache, path)
	runner.remove = app.deleteRegistryNode
	run(t, runner)

	select {
	case <-stopped:
	case <-time.After(3 * time.Second):
		t.Fatal("resumed removal left the live control session open")
	}

	_, ok := app.state.GetNodeByID(node.ID())
	require.False(t, ok, "node remained registered")

	_, err := app.state.DB().GetNodeByID(node.ID())
	require.ErrorIs(t, err, gorm.ErrRecordNotFound)
	require.Equal(t, "11", gentility.sinces()[0])
	require.NoError(t, app.deleteRegistryNode(node.ID()), "replayed removal must succeed")
}

func registeredRemovalNode(t *testing.T, app *Headscale) types.NodeView {
	t.Helper()

	count := 0
	for range app.state.ListNodes().All() {
		count++
	}

	user := app.state.CreateUserForTest(fmt.Sprintf("departing-%d", count))
	pak, err := app.state.CreatePreAuthKey(user.TypedID(), false, false, nil, nil)
	require.NoError(t, err)

	nodeKey := key.NewNode()
	_, err = app.handleRegisterWithAuthKey(tailcfg.RegisterRequest{
		Auth:    &tailcfg.RegisterResponseAuth{AuthKey: pak.Key},
		NodeKey: nodeKey.Public(), Hostinfo: &tailcfg.Hostinfo{Hostname: "departing-node"},
	}, key.NewMachine().Public())
	require.NoError(t, err)

	node, ok := app.state.GetNodeByNodeKey(nodeKey.Public())
	require.True(t, ok)

	return node
}

// sweepApp is an app in registry mode whose registry answers every World read
// with what the test says, wired as the head wires itself when it serves: a read
// answered "removed" deletes the node.
func sweepApp(t *testing.T, answer http.HandlerFunc) *Headscale {
	t.Helper()

	server := httptest.NewServer(answer)
	t.Cleanup(server.Close)

	dir := t.TempDir()
	cfg := types.Config{
		ServerURL:           "http://localhost:8080",
		NoisePrivateKeyPath: dir + "/noise_private.key",
		RegistryURL:         server.URL,
		RegistryBearer:      "secret",
		Database: types.DatabaseConfig{
			Type:   "sqlite3",
			Sqlite: types.SqliteConfig{Path: dir + "/headscale_test.db"},
		},
		Policy: types.PolicyConfig{Mode: types.PolicyModeDB},
		Tuning: types.Tuning{BatchChangeDelay: 100 * time.Millisecond, BatcherWorkers: 1},
	}

	app, err := NewHeadscale(&cfg)
	require.NoError(t, err)

	app.mapBatcher = mapper.NewBatcherAndMapper(&cfg, app.state)
	app.followRegistry()
	// This registry answers reads of Worlds and nothing else, so the nodes
	// of these tests register without being recorded with it.
	app.state.SetRegistryHook(nil)
	app.mapBatcher.Start()
	t.Cleanup(app.mapBatcher.Close)

	return app
}

// A sweep covers every node registered on the head, held World or none, and
// only the registry saying "removed" in its own words deletes one.
func TestRegistrySweepRemovesOnlyExplicitlyRemovedNodes(t *testing.T) {
	for _, tc := range []struct {
		name    string
		status  int
		body    string
		removed bool
		settled bool
	}{
		{"removed", http.StatusNotFound, `{"error":"removed"}`, true, true},
		{"unknown", http.StatusNotFound, `{"error":"unknown_node"}`, false, true},
		{"html", http.StatusNotFound, `<html>Not found</html>`, false, false},
		{"unavailable", http.StatusServiceUnavailable, `{"error":"unavailable"}`, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var asked atomic.Int32

			app := sweepApp(t, func(w http.ResponseWriter, _ *http.Request) {
				asked.Add(1)
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(tc.status)
				fmt.Fprint(w, tc.body)
			})
			node := registeredRemovalNode(t, app)

			app.mapBatcher.SweepWorlds(app.registeredNodes())

			if tc.removed {
				waitFor(t, "the removed node to be deleted", func() bool {
					_, present := app.state.GetNodeByID(node.ID())

					return !present
				})
			} else {
				waitFor(t, "the node to be asked about", func() bool { return asked.Load() > 0 })

				// Long enough for a removal to have been acted on, had
				// the answer been taken for one.
				require.Never(t, func() bool {
					_, present := app.state.GetNodeByID(node.ID())

					return !present
				}, 100*time.Millisecond, 10*time.Millisecond, "only an explicit removal deregisters a node")
			}

			if tc.settled {
				waitFor(t, "the sweep to settle", app.mapBatcher.SweepSettled)
			} else {
				require.False(t, app.mapBatcher.SweepSettled(), "the incomplete sweep must remain owed")
			}
		})
	}
}

func TestRegistrySweepContinuesPastFailedNode(t *testing.T) {
	var failing atomic.Pointer[string]

	app := sweepApp(t, func(w http.ResponseWriter, r *http.Request) {
		if id := failing.Load(); id != nil && strings.HasSuffix(r.URL.Path, "/"+*id) {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}

		w.WriteHeader(http.StatusNotFound)
		fmt.Fprint(w, `{"error":"removed"}`)
	})
	first := registeredRemovalNode(t, app)
	second := registeredRemovalNode(t, app)

	failingID := registry.NodeID(first.ID().Uint64())
	failing.Store(&failingID)

	app.mapBatcher.SweepWorlds(app.registeredNodes())

	waitFor(t, "the second node to be deleted", func() bool {
		_, present := app.state.GetNodeByID(second.ID())

		return !present
	})

	_, firstPresent := app.state.GetNodeByID(first.ID())
	require.True(t, firstPresent, "one failed lookup must not remove the node it failed for")
	require.False(t, app.mapBatcher.SweepSettled(), "the incomplete sweep must remain owed")
}

func TestRegistrySweepTimeoutRetainsNode(t *testing.T) {
	asked := make(chan struct{}, 8)

	app := sweepApp(t, func(_ http.ResponseWriter, r *http.Request) {
		asked <- struct{}{}

		<-r.Context().Done()
	})
	node := registeredRemovalNode(t, app)

	app.mapBatcher.SweepWorlds(app.registeredNodes())

	select {
	case <-asked:
	case <-time.After(5 * time.Second):
		t.Fatal("the swept node was never asked about")
	}

	_, present := app.state.GetNodeByID(node.ID())
	require.True(t, present, "timeout cannot authorize removal")
	require.False(t, app.mapBatcher.SweepSettled())
}

func TestRunnerRemovalFailureKeepsCursor(t *testing.T) {
	runner := newRegistryRunner(nil, newFakeWorldCache(), filepath.Join(t.TempDir(), "cache.json"))
	cursor := int64(11)
	runner.cursor = &cursor
	failure := errTestRegistryDelete
	runner.remove = func(types.NodeID) error { return failure }
	require.ErrorIs(t, runner.apply(registry.Change{Kind: "removed", Seq: 12, HeadNodeID: "3", WorldRevision: 8}), failure)
	require.Equal(t, int64(11), *runner.cursor)
}

// An event the head cannot use records a sweep and starts none: a stream of
// them would otherwise be a stream of sweeps. The sweep is handed over at the
// next connect.
func TestRunnerUnusableEventPersistsSweepWithoutSweepingInline(t *testing.T) {
	for _, kind := range []string{"future-kind", "world", "removed"} {
		t.Run(kind, func(t *testing.T) {
			cache := newFakeWorldCache()
			path := filepath.Join(t.TempDir(), "cache.json")
			runner := newRegistryRunner(nil, cache, path)
			require.NoError(t, runner.apply(registry.Change{Kind: kind, Seq: 12, HeadNodeID: "invalid", WorldRevision: 8}))
			require.Empty(t, cache.taken())
			require.Equal(t, int64(12), *runner.cursor)

			data, err := os.ReadFile(path)
			require.NoError(t, err)

			var saved map[string]any
			require.NoError(t, json.Unmarshal(data, &saved))
			require.Equal(t, true, saved["sweep_owed"])
		})
	}
}

// worldChange is one event as the runner handed it to the cache.
type worldChange struct {
	node     types.NodeID
	revision int64
}

// fakeWorldCache records what the runner did to the head's World cache and in
// what order, since the order is the contract: the disk cache is loaded before
// the stream is followed, and a sweep that is owed is handed over before an
// event is.
type fakeWorldCache struct {
	mu      sync.Mutex
	steps   []string
	loaded  map[types.NodeID]*registry.World
	named   map[types.NodeID]int64
	worlds  map[types.NodeID]*registry.World
	unread  map[types.NodeID]int64
	settled bool

	// shut and refused are what the cache says is closed and refused, and
	// loadedMarks what it was handed at boot. unsaved is the signal that
	// what it holds has changed; kept is what it was last told to keep.
	shut        []types.NodeID
	refused     map[types.NodeID]mapper.WorldRefusal
	loadedMarks mapper.WorldMarks
	unsaved     chan struct{}
	answered    chan struct{}
	kept        []types.NodeID

	// up is whether it was last told that the stream is connected.
	up bool

	// lines is how many of the stream's lines it has been told of.
	lines int

	// changes is every event handed over, for a test to wait on.
	changes chan worldChange
}

func newFakeWorldCache() *fakeWorldCache {
	return &fakeWorldCache{
		worlds:   map[types.NodeID]*registry.World{},
		changes:  make(chan worldChange, 32),
		unsaved:  make(chan struct{}, 1),
		answered: make(chan struct{}, 1),
	}
}

func (f *fakeWorldCache) WorldChanged(nodeID types.NodeID, revision int64) {
	f.mu.Lock()
	f.steps = append(f.steps, fmt.Sprintf("changed %d@%d", nodeID, revision))
	f.mu.Unlock()

	f.changes <- worldChange{nodeID, revision}
}

func (f *fakeWorldCache) SweepWorlds(nodes []types.NodeID) {
	f.mu.Lock()
	defer f.mu.Unlock()

	f.steps = append(f.steps, fmt.Sprintf("sweep %v", nodes))
}

func (f *fakeWorldCache) SweepSettled() bool {
	f.mu.Lock()
	defer f.mu.Unlock()

	return f.settled
}

func (f *fakeWorldCache) FeedLine() {
	f.mu.Lock()
	defer f.mu.Unlock()

	f.lines++
}

func (f *fakeWorldCache) FeedConnected(connected bool) {
	f.mu.Lock()
	defer f.mu.Unlock()

	f.up = connected

	if connected {
		f.steps = append(f.steps, "feed up")
	} else {
		f.steps = append(f.steps, "feed down")
	}
}

func (f *fakeWorldCache) SnapshotWorlds() (map[types.NodeID]*registry.World, mapper.WorldMarks) {
	f.mu.Lock()
	defer f.mu.Unlock()

	// Copies, as the store's own are: the runner reads what it is handed
	// after this returns, while a test goes on changing what the cache
	// holds.
	return maps.Clone(f.worlds), mapper.WorldMarks{
		Changed: maps.Clone(f.unread),
		Refused: maps.Clone(f.refused),
		Closed:  slices.Clone(f.shut),
	}
}

func (f *fakeWorldCache) WorldsUnsaved() <-chan struct{} { return f.unsaved }

func (f *fakeWorldCache) WorldAnswered() <-chan struct{} { return f.answered }

func (f *fakeWorldCache) KeepWorlds(nodes []types.NodeID) {
	f.mu.Lock()
	defer f.mu.Unlock()

	f.kept = nodes
	f.steps = append(f.steps, "keep")
}

func (f *fakeWorldCache) LoadWorlds(worlds map[types.NodeID]*registry.World, marks mapper.WorldMarks) {
	f.mu.Lock()
	defer f.mu.Unlock()

	f.loaded = worlds
	f.named = marks.Changed
	f.loadedMarks = marks
	f.steps = append(f.steps, "load")
}

func (f *fakeWorldCache) taken() []string {
	f.mu.Lock()
	defer f.mu.Unlock()

	return append([]string(nil), f.steps...)
}

// sweeps is how many sweeps the runner has handed over.
func (f *fakeWorldCache) sweeps() int {
	count := 0

	for _, step := range f.taken() {
		if strings.HasPrefix(step, "sweep ") {
			count++
		}
	}

	return count
}

// fakeGentility is the change stream as Gentility serves it: SSE frames in the
// shape GentilityWeb.Overlay.Overlay.HeadController writes, one connection at
// a time, scripted per connection.
type fakeGentility struct {
	mu sync.Mutex

	// since is the raw ?since= of every connection, "" when the parameter
	// was omitted — which is what a head with no cursor sends and is not
	// the same request as since=0.
	since []string

	// script answers connection n. A nil entry serves nothing and holds
	// the connection open until the test's context ends.
	script []func(w http.ResponseWriter, flush func())
}

func newFakeGentility(script ...func(w http.ResponseWriter, flush func())) *fakeGentility {
	return &fakeGentility{script: script}
}

func (f *fakeGentility) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	n := len(f.since)
	f.since = append(f.since, r.URL.Query().Get("since"))

	var act func(http.ResponseWriter, func())
	if n < len(f.script) {
		act = f.script[n]
	}
	f.mu.Unlock()

	// Nothing here waits on the test: a handler that did would hold the
	// server's Close, and a test that had already failed would run out its
	// timeout instead of ending.
	flusher, _ := w.(http.Flusher)
	flush := func() {
		if flusher != nil {
			flusher.Flush()
		}
	}

	if act == nil {
		// An open stream with nothing on it: the 200 arrives, and then
		// no line ever does. That is what the idle watchdog exists for,
		// and it is not the same as a peer that never answers at all.
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		flush()

		<-r.Context().Done()

		return
	}

	act(w, flush)
}

func (f *fakeGentility) sinces() []string {
	f.mu.Lock()
	defer f.mu.Unlock()

	return append([]string(nil), f.since...)
}

// events writes SSE frames the way the controller does — "id: <seq>", one
// "data:" line, blank line — and then ends the response, which is a clean end
// of stream the head reconnects from.
func events(changes ...registry.Change) func(http.ResponseWriter, func()) {
	return func(w http.ResponseWriter, flush func()) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)

		for _, c := range changes {
			fmt.Fprintf(w, "id: %d\ndata: {\"seq\":%d,\"head_node_id\":%q,\"world_revision\":%d}\n\n",
				c.Seq, c.Seq, c.HeadNodeID, c.WorldRevision)
			flush()
		}
	}
}

func gone(horizon int64) func(http.ResponseWriter, func()) {
	return func(w http.ResponseWriter, _ func()) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusGone)
		fmt.Fprintf(w, `{"error":"behind_horizon","compaction_horizon":%d}`, horizon)
	}
}

// serve starts one fake Gentility. Its Close is registered BEFORE the runner's
// is, so cleanup's LIFO order stops the runner first: closing a server a head
// is still streaming from blocks for five seconds and says so.
func serve(t *testing.T, gentility *fakeGentility) *httptest.Server {
	t.Helper()

	server := httptest.NewServer(gentility)
	t.Cleanup(server.Close)

	return server
}

// testRunner is a runner wired to one fake Gentility, with the delays wound
// down to what a test can wait for.
func testRunner(
	t *testing.T,
	server *httptest.Server,
	cache *fakeWorldCache,
	path string,
) (*registryRunner, chan worldChange) {
	t.Helper()

	runner := newRegistryRunner(
		registry.New(server.URL, "secret", registry.WithIdleTimeout(150*time.Millisecond)),
		cache,
		path,
	)
	runner.backoff = 5 * time.Millisecond
	runner.backoffMax = 20 * time.Millisecond
	runner.saveEvery = 0

	return runner, cache.changes
}

// run restores and then starts the runner, in that order and on that
// goroutine, which is what app.go does and what the ordering is for.
func run(t *testing.T, runner *registryRunner) {
	t.Helper()

	runner.restore()

	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})

	go func() {
		defer close(done)
		runner.run(ctx)
	}()

	// With a deadline: a runner that does not stop is a failure of the
	// test that started it, and not ten minutes of nothing followed by the
	// whole package timing out.
	t.Cleanup(func() {
		cancel()

		select {
		case <-done:
		case <-time.After(10 * time.Second):
			t.Error("the runner did not stop within ten seconds of being told to")
		}
	})
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}

		time.Sleep(2 * time.Millisecond)
	}

	t.Fatalf("timed out waiting for %s", what)
}

// A sweep that is owed is handed over and never waited for: the event behind
// it is delivered at once, and the obligation stays on the disk for as long as
// the cache has not settled it. A cursor with nothing owed sweeps nothing.
func TestRunnerSweepDoesNotBlockEventsAndResumeSkipsSweep(t *testing.T) {
	for _, owed := range []bool{false, true} {
		t.Run(strconv.FormatBool(owed), func(t *testing.T) {
			gentility := newFakeGentility(events(registry.Change{Seq: 12, HeadNodeID: "3", WorldRevision: 1}))
			server := serve(t, gentility)
			path := filepath.Join(t.TempDir(), "cache.json")
			cursor := int64(11)
			require.NoError(t, saveRegistryCache(path, registryCache{Cursor: &cursor, SweepOwed: owed}))

			cache := newFakeWorldCache()
			runner, changes := testRunner(t, server, cache, path)
			runner.nodes = func() []types.NodeID { return []types.NodeID{3, 4} }
			run(t, runner)

			select {
			case <-changes:
			case <-time.After(3 * time.Second):
				t.Fatal("an unsettled sweep blocked event delivery")
			}

			waitFor(t, "persisted event cursor and sweep obligation", func() bool {
				saved, err := loadRegistryCache(path)
				return err == nil && saved.Cursor != nil && *saved.Cursor == 12 && saved.SweepOwed == owed
			})

			waitFor(t, "a reconnect", func() bool { return len(gentility.sinces()) > 2 })

			if owed {
				require.Equal(t, 1, cache.sweeps(), "an unsettled sweep is left to run, not started again")
				require.Contains(t, cache.taken(), "sweep [3 4]", "and it covers the registered nodes")
			} else {
				require.Zero(t, cache.sweeps())
			}
		})
	}
}

// The obligation comes off when the cache says the registry has answered
// about every node, and not before.
func TestRunnerTakesTheSweepOffOnceItSettles(t *testing.T) {
	gentility := newFakeGentility()
	server := serve(t, gentility)
	path := filepath.Join(t.TempDir(), "cache.json")
	cursor := int64(11)
	require.NoError(t, saveRegistryCache(path, registryCache{Cursor: &cursor, SweepOwed: true}))

	cache := newFakeWorldCache()
	runner, _ := testRunner(t, server, cache, path)
	run(t, runner)

	waitFor(t, "the sweep to be handed over", func() bool { return cache.sweeps() == 1 })

	saved, err := loadRegistryCache(path)
	require.NoError(t, err)
	require.True(t, saved.SweepOwed)

	cache.mu.Lock()
	cache.settled = true
	cache.mu.Unlock()

	waitFor(t, "the obligation to come off the disk", func() bool {
		saved, err := loadRegistryCache(path)

		return err == nil && !saved.SweepOwed
	})

	require.Equal(t, 1, cache.sweeps())
}

// A head with no cursor asked for the tail, so whatever happened between two
// streams was never sent to it: it owes a sweep on every connect.
func TestRunnerWithNoCursorSweepsOnEveryConnect(t *testing.T) {
	gentility := newFakeGentility(events(), events(), events())
	server := serve(t, gentility)

	cache := newFakeWorldCache()
	cache.settled = true

	runner, _ := testRunner(t, server, cache, filepath.Join(t.TempDir(), "cache.json"))
	run(t, runner)

	waitFor(t, "three connects", func() bool { return len(gentility.sinces()) >= 3 })
	waitFor(t, "a sweep for each", func() bool { return cache.sweeps() >= 3 })
}

// The cache is told when the stream is up and when it is not, which is what
// decides whether it asks on a timer and whether a refusal counts.
func TestRunnerTellsTheCacheWhenTheStreamIsUp(t *testing.T) {
	gentility := newFakeGentility(events(registry.Change{Seq: 5, HeadNodeID: "3", WorldRevision: 1}))
	server := serve(t, gentility)

	cache := newFakeWorldCache()
	runner, changes := testRunner(t, server, cache, filepath.Join(t.TempDir(), "cache.json"))
	run(t, runner)

	<-changes

	waitFor(t, "the stream to end", func() bool {
		taken := cache.taken()

		return len(taken) >= 5
	})

	assert.Equal(t, []string{"load", "feed up", "sweep []", "changed 3@1", "feed down"}, cache.taken()[:5])
}

func TestRunnerFollowsTheStreamAndResumesFromItsCursor(t *testing.T) {
	gentility := newFakeGentility(
		events(
			registry.Change{Seq: 11, HeadNodeID: "3", WorldRevision: 1},
			registry.Change{Seq: 12, HeadNodeID: "4", WorldRevision: 2},
		),
	)
	server := serve(t, gentility)

	cache := newFakeWorldCache()
	runner, changes := testRunner(t, server, cache, filepath.Join(t.TempDir(), "cache.json"))
	run(t, runner)

	first := <-changes
	second := <-changes

	assert.Equal(t, worldChange{node: 3, revision: 1}, first)
	assert.Equal(t, worldChange{node: 4, revision: 2}, second,
		"the cache is told which node and which revision; the read and the wake are its own")

	waitFor(t, "a reconnect", func() bool { return len(gentility.sinces()) > 1 })

	sinces := gentility.sinces()
	assert.Equal(t, "", sinces[0], "a head with no cursor asks for the tail, not since=0")
	assert.Equal(t, "12", sinces[1], "the reconnect resumes from the last applied seq")
}

// The ready gate, from the runner's side: an owed sweep is not merely handed
// over, it is handed over BEFORE the first event is. A cache told of an event
// first would read that node, be answered, and take the answer for one that
// covers the gap.
func TestRunnerSweepsBeforeItServesAnEvent(t *testing.T) {
	gentility := newFakeGentility(
		events(registry.Change{Seq: 5, HeadNodeID: "3", WorldRevision: 1}),
	)
	server := serve(t, gentility)

	cache := newFakeWorldCache()
	runner, changes := testRunner(t, server, cache, filepath.Join(t.TempDir(), "cache.json"))
	run(t, runner)

	<-changes

	assert.Equal(t, []string{"load", "feed up", "sweep []", "changed 3@1"}, cache.taken()[:4],
		"the disk cache is loaded, then swept, and only then is an event served")
}

// A cursor below the compaction horizon is answered 410 before a single event
// is delivered. The cursor is spent — every seq below the horizon is gone — so
// the head clears it and reconnects asking for the TAIL. Not since=0: zero is
// a point Gentility has already compacted away, and asking for it would earn
// the same 410 forever.
func TestRunnerClearsItsCursorOnAGone(t *testing.T) {
	gentility := newFakeGentility(
		gone(900),
		events(registry.Change{Seq: 901, HeadNodeID: "3", WorldRevision: 1}),
	)
	server := serve(t, gentility)

	path := filepath.Join(t.TempDir(), "cache.json")
	stale := int64(7)
	require.NoError(t, saveRegistryCache(path, registryCache{Cursor: &stale}))

	cache := newFakeWorldCache()
	runner, changes := testRunner(t, server, cache, path)
	run(t, runner)

	<-changes

	sinces := gentility.sinces()
	require.GreaterOrEqual(t, len(sinces), 2)
	assert.Equal(t, "7", sinces[0], "the persisted cursor is what is tried first")
	assert.Equal(t, "", sinces[1], "a spent cursor is cleared, and the head asks for the tail")

	waitFor(t, "the new cursor to reach the disk", func() bool {
		loaded, err := loadRegistryCache(path)

		return err == nil && loaded.Cursor != nil && *loaded.Cursor == 901
	})
}

// The cursor survives the process. A head that restarts picks the stream up
// where it left off rather than replaying it or skipping it.
func TestRunnerPersistsItsCursorAcrossARestart(t *testing.T) {
	path := filepath.Join(t.TempDir(), "cache.json")

	first := newFakeGentility(events(registry.Change{Seq: 12, HeadNodeID: "3", WorldRevision: 1}))
	firstServer := httptest.NewServer(first)

	firstRunner, changes := testRunner(t, firstServer, newFakeWorldCache(), path)
	firstCtx, stop := context.WithCancel(t.Context())
	stopped := make(chan struct{})

	go func() {
		defer close(stopped)
		firstRunner.run(firstCtx)
	}()

	<-changes
	waitFor(t, "the cursor to reach the disk", func() bool {
		loaded, err := loadRegistryCache(path)

		return err == nil && loaded.Cursor != nil
	})

	stop()
	<-stopped
	firstServer.Close()

	// A new process, the same state directory.
	second := newFakeGentility(nil)
	secondServer := serve(t, second)

	secondRunner, _ := testRunner(t, secondServer, newFakeWorldCache(), path)
	run(t, secondRunner)

	waitFor(t, "the restarted head to subscribe", func() bool { return len(second.sinces()) > 0 })
	assert.Equal(t, "12", second.sinces()[0])
}

// Fail-static across a restart: the head boots to a Gentility it cannot reach,
// and the netmaps it last rendered are back in the mapper's cache before the
// first client asks for one. It keeps retrying, and does not spin.
func TestRunnerServesAPersistedCacheWhenGentilityIsUnreachable(t *testing.T) {
	server := httptest.NewServer(newFakeGentility())
	server.Close() // nothing is listening; every connection is refused

	path := filepath.Join(t.TempDir(), "cache.json")
	require.NoError(t, saveRegistryCache(path, registryCache{
		Worlds: map[string]*registry.World{"3": cachedWorld("3")},
	}))

	cache := newFakeWorldCache()
	runner, _ := testRunner(t, server, cache, path)
	run(t, runner)

	waitFor(t, "the persisted worlds to be restored", func() bool {
		cache.mu.Lock()
		defer cache.mu.Unlock()

		return cache.loaded != nil
	})

	cache.mu.Lock()
	assert.Equal(t, map[types.NodeID]*registry.World{types.NodeID(3): cachedWorld("3")}, cache.loaded)
	cache.mu.Unlock()
}

// An open connection is not a working stream, and nothing in TCP tells the two
// apart. Gentility heartbeats every 15s, so silence past the idle window is a
// stream that has stopped: the head tears it down and reconnects with the
// cursor it has.
func TestRunnerReconnectsAfterAnIdleStream(t *testing.T) {
	gentility := newFakeGentility(nil, nil)
	server := serve(t, gentility)

	cache := newFakeWorldCache()
	runner, _ := testRunner(t, server, cache, filepath.Join(t.TempDir(), "cache.json"))
	run(t, runner)

	waitFor(t, "the idle stream to be replaced", func() bool { return len(gentility.sinces()) > 1 })
}

// A head that cannot read its cache file starts cold rather than not starting:
// everything in it can be asked for again, so a corrupt cache costs a full
// refresh and never a boot.
func TestRunnerStartsColdOnAnUnreadableCache(t *testing.T) {
	gentility := newFakeGentility(nil)
	server := serve(t, gentility)

	path := filepath.Join(t.TempDir(), "cache.json")
	require.NoError(t, writeUnreadable(path))

	cache := newFakeWorldCache()
	runner, _ := testRunner(t, server, cache, path)
	run(t, runner)

	waitFor(t, "the head to subscribe anyway", func() bool { return len(gentility.sinces()) > 0 })
	assert.Equal(t, "", gentility.sinces()[0], "a cache it could not read leaves it with no cursor")
}

// # A cache the head cannot write is the fault that looks like nothing
//
// Nothing stops: the head serves, follows the stream and refreshes exactly as
// it did. What it loses is the whole of fail-static across a restart — it
// comes back with no cursor and no documents, and full-refreshes every node
// before it can serve any of them. The usual cause is a bind-mounted volume
// still owned by root, and the only symptom is a log line.
//
// So the first one is an Error and the rest are Warns, throttled: an alarm
// that fires once is one an operator can act on, and an alarm that fires every
// second is one they filter.
func TestRunnerReportsTheFirstCacheSaveFailureAtError(t *testing.T) {
	logs := captureLogs(t)

	cache := newFakeWorldCache()
	runner := newRegistryRunner(nil, cache, unwritablePath(t))
	runner.saveEvery = 0
	runner.reportEvery = 0

	for range 5 {
		runner.dirty = true
		runner.save()
	}

	assert.Equal(t, 1, strings.Count(logs.String(), `"level":"error"`),
		"the first failure is the news")
	assert.Equal(t, 4, strings.Count(logs.String(), `"level":"warn"`),
		"the rest are warnings")
	assert.Contains(t, logs.String(), "could not persist the registry cache")
}

// The throttle: the cause of an unwritable volume never changes and the file
// is written once a second, so a head that says so every second is a head
// nobody reads.
func TestRunnerThrottlesRepeatedCacheSaveFailures(t *testing.T) {
	logs := captureLogs(t)

	cache := newFakeWorldCache()
	runner := newRegistryRunner(nil, cache, unwritablePath(t))
	runner.saveEvery = 0

	for range 5 {
		runner.dirty = true
		runner.save()
	}

	assert.Equal(t, 1, strings.Count(logs.String(), `"level":"error"`))
	assert.Equal(t, 0, strings.Count(logs.String(), `"level":"warn"`),
		"nothing repeats inside the report interval")
}

// A save that works after a run of failures is the fault clearing, and the
// next failure is a new fault rather than a continuation of the old one.
func TestRunnerReportsAFreshCacheFailureAgain(t *testing.T) {
	logs := captureLogs(t)

	dir := t.TempDir()

	cache := newFakeWorldCache()
	runner := newRegistryRunner(nil, cache, filepath.Join(dir, "cache.json"))
	runner.saveEvery = 0
	runner.reportEvery = time.Hour

	runner.path = unwritablePath(t)
	runner.dirty = true
	runner.save()

	runner.path = filepath.Join(dir, "cache.json")
	runner.dirty = true
	runner.save()

	runner.path = unwritablePath(t)
	runner.dirty = true
	runner.save()

	assert.Equal(t, 2, strings.Count(logs.String(), `"level":"error"`),
		"a failure after a working save is a new fault, not a continuation")
}

// A cache that saves says nothing at all.
func TestRunnerIsSilentWhenTheCacheSaves(t *testing.T) {
	logs := captureLogs(t)

	cache := newFakeWorldCache()
	runner := newRegistryRunner(nil, cache, filepath.Join(t.TempDir(), "cache.json"))
	runner.saveEvery = 0

	runner.dirty = true
	runner.save()

	assert.NotContains(t, logs.String(), `"level":"error"`)
	assert.NotContains(t, logs.String(), `"level":"warn"`)
}

// unwritablePath names a cache file under a path that is a regular file, so
// the directory the save has to make cannot be made. It stands in for the
// real fault — a volume the head's uid does not own — without needing one.
func unwritablePath(t *testing.T) string {
	t.Helper()

	blocker := filepath.Join(t.TempDir(), "not-a-directory")
	require.NoError(t, os.WriteFile(blocker, []byte("x"), 0o600))

	return filepath.Join(blocker, "cache.json")
}

// captureLogs points the global zerolog logger at a buffer for one test. The
// runner reports through the package-level logger, which is where an operator
// reads this and where a test has to.
//
// The global LEVEL is lowered with it: something in this package's test set
// raises it, and a Warn the filter swallowed reads exactly like a Warn that
// was never made.
func captureLogs(t *testing.T) *bytes.Buffer {
	t.Helper()

	var buf bytes.Buffer

	previous := log.Logger
	previousLevel := zerolog.GlobalLevel()

	log.Logger = zerolog.New(&buf)
	zerolog.SetGlobalLevel(zerolog.TraceLevel)

	t.Cleanup(func() {
		log.Logger = previous
		zerolog.SetGlobalLevel(previousLevel)
	})

	return &buf
}

// TestRunnerRestoreHappensBeforeRunIsStarted pins the ordering M5 is about.
// The cache is on the disk precisely so a head that boots to an unreachable
// Gentility serves the netmaps it last rendered; run is a goroutine and the
// listeners come up beside it, so a restore made as run's first statement is
// one a first poll can beat. Loading it is the caller's move, made before the
// goroutine exists.
func TestRunnerRestoreHappensBeforeRunIsStarted(t *testing.T) {
	path := filepath.Join(t.TempDir(), "cache.json")
	cursor := int64(9)

	require.NoError(t, saveRegistryCache(path, registryCache{
		Cursor: &cursor,
		Worlds: map[string]*registry.World{"3": cachedWorld("3")},
	}))

	gentility := newFakeGentility(nil)
	server := serve(t, gentility)

	cache := newFakeWorldCache()
	runner, _ := testRunner(t, server, cache, path)

	// Nothing has run yet.
	require.Empty(t, cache.taken())

	runner.restore()

	assert.Equal(t, []string{"load"}, cache.taken(),
		"the disk cache is in place before the runner is started")

	cache.mu.Lock()
	assert.Equal(t, map[types.NodeID]*registry.World{types.NodeID(3): cachedWorld("3")}, cache.loaded)
	cache.mu.Unlock()

	require.NotNil(t, runner.cursor)
	assert.Equal(t, int64(9), *runner.cursor)
}
