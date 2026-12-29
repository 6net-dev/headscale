package hscontrol

import (
	"context"
	"errors"
	"math/rand/v2"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/juanfont/headscale/hscontrol/mapper"
	"github.com/juanfont/headscale/hscontrol/registry"
	"github.com/juanfont/headscale/hscontrol/state"
	"github.com/juanfont/headscale/hscontrol/types"
	"github.com/juanfont/headscale/hscontrol/types/change"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/rs/zerolog/log"
)

var errRegistryRemovalUnconfigured = errors.New("registry removal handler is not configured")

const (
	// registryReconnectDelay is the first wait after a stream ends, and the
	// unit the backoff doubles.
	registryReconnectDelay = 3 * time.Second

	// registryReconnectMax caps it. A head that has been away for a minute
	// is a head with a revocation SLA to meet (design §4: "the revocation
	// SLA is therefore 'head reachable', measured and alerted on"), so the
	// ceiling is low enough that recovery is prompt and high enough that a
	// Gentility restarting is not being hammered by every head at once.
	registryReconnectMax = 60 * time.Second

	// registryEarlySpread is the most that an attempt made before its delay
	// has run is held back, so that heads which lost one registry do not
	// all ask for the stream at the moment it answers them.
	registryEarlySpread = time.Second

	// registrySaveInterval throttles the cache file. The cursor moves once
	// per change, and a Gentility rendering a busy installation would
	// otherwise have every head writing its state volume per event.
	//
	// What a throttled write costs on a crash is a replay of at most a
	// second of the stream, and a replay is free: an event whose revision
	// the head already holds is read by nobody and wakes nobody.
	registrySaveInterval = time.Second

	// registryRefusedAfter is how long the registry may refuse the stream
	// before the head says so at Error, and registryRefusedEvery how often
	// it says so again.
	registryRefusedAfter = 30 * time.Second
	registryRefusedEvery = time.Minute

	// registryStopWait is how long a shutdown waits for the runner to
	// write its cache.
	registryStopWait = 5 * time.Second

	// registryReportInterval throttles the REPORT of a cache that will not
	// save. The save itself is attempted every time; what is bounded here
	// is how often a head whose state volume is not writable says so, since
	// the cause never changes and the file is written once a second.
	registryReportInterval = time.Minute
)

// registryFeedDownSince is when the change stream was last lost, in Unix
// nanoseconds, and zero while it is connected. The gauge below is read from
// it at scrape time, so it rises by itself while nothing happens.
var registryFeedDownSince atomic.Int64

var registryFeedDown = promauto.NewGaugeFunc(prometheus.GaugeOpts{
	Namespace: prometheusNamespace,
	Name:      "registry_feed_down_seconds",
	Help: "seconds since the registry's change stream last answered; " +
		"zero while it is connected, and on a head with no registry",
}, func() float64 {
	since := registryFeedDownSince.Load()
	if since == 0 {
		return 0
	}

	return time.Since(time.Unix(0, since)).Seconds()
})

// worldCache is the head's held Worlds as the change-stream runner drives
// them. [mapper.Batcher] is the implementation; it is an interface here
// because the runner's whole job is the ORDER it does these in, and that is
// worth asserting without a control plane behind it.
type worldCache interface {
	// WorldChanged is what an event on the stream means: this node's
	// World is at this revision now. The cache reads it and wakes the
	// node; the runner does neither.
	WorldChanged(nodeID types.NodeID, revision int64)

	// SweepWorlds marks every held World, and every node named, as owing
	// a read, and returns at once. SweepSettled says whether the registry
	// has since answered about all of them.
	SweepWorlds(nodes []types.NodeID)
	SweepSettled() bool

	// FeedConnected is told when the stream connects and when it ends,
	// and FeedLine of every line it delivers, heartbeats included.
	FeedConnected(connected bool)
	FeedLine()

	// SnapshotWorlds and LoadWorlds are the two halves of the disk cache:
	// the Worlds held, and what is known of the nodes whose Worlds are not
	// current.
	SnapshotWorlds() (map[types.NodeID]*registry.World, mapper.WorldMarks)
	LoadWorlds(worlds map[types.NodeID]*registry.World, marks mapper.WorldMarks)

	// WorldsUnsaved is signalled when what SnapshotWorlds answers has
	// changed without an event: a read landed, a node was closed.
	WorldsUnsaved() <-chan struct{}

	// WorldAnswered is signalled when the registry answers a read of a
	// World while the stream is down.
	WorldAnswered() <-chan struct{}

	// KeepWorlds drops what is held about every node that is not one of
	// these and that the cache holds no World for.
	KeepWorlds(nodes []types.NodeID)
}

// changeStream is Gentility as the runner uses it: one long-lived
// subscription. [registry.Client] is the implementation.
type changeStream interface {
	Changes(ctx context.Context, since *int64, h registry.ChangeHandler) error
}

// registryRunner follows Gentility's change stream for the life of the
// process, and is the head's whole answer to "how does a grant change reach a
// device".
//
// # What one event means
//
// An event names a node and a revision, and nothing else: the World itself is
// fetched back by head node id, because a payload here would be a second,
// unordered copy of a stream whose only value is that it is ordered. Applying
// one is a single move — tell the cache the node is at that revision — and it
// is idempotent, which is what makes a replayed cursor free: a revision the
// cache already holds is read by nobody and wakes nobody.
//
// The read and the wake are the cache's. It reads the one node the event
// names, keeps serving the node's last World until the read lands, and wakes
// that node then. The runner used to forget the World and wake the node at
// once, which made every map built before the read landed a read of its own.
//
// # What a reconnect means
//
// A valid cursor resumes the feed without a sweep. A cold start, horizon gap,
// or unusable event records a sweep obligation, which the next connect hands
// to the cache: every node is marked as owing a read, and the cache reads them
// under its own pace. Nothing here waits for it, so an event is never held up
// behind a sweep, and the obligation stays recorded until the registry has
// answered about every node.
//
// # What being cut off means
//
// Fail-static, never fail-closed. A head that cannot reach Gentility keeps
// serving the netmaps it last rendered — including access Gentility has since
// revoked — for as long as the cut lasts, and that is a deliberate choice
// design §4 makes and measures rather than a gap. It survives a restart
// because the cache is on disk.
type registryRunner struct {
	stream changeStream
	worlds worldCache
	path   string
	remove func(types.NodeID) error

	// nodes is every node registered on this head, which a sweep has to
	// cover as well as every World held: a removal may have been missed for
	// a node the head holds no World for.
	nodes func() []types.NodeID

	// backoff and backoffMax bound the reconnect wait; saveEvery throttles
	// the cache file. Fields rather than constants so a test can wind them
	// down to what it can wait for.
	backoff    time.Duration
	backoffMax time.Duration
	saveEvery  time.Duration

	// mu guards the fields from here to reportEvery. They are changed on
	// run's own goroutine — [registry.ChangeHandler] promises both
	// callbacks are made on the goroutine that called Changes — and read
	// by [registryRunner.follow], which writes the file when a read lands.
	mu sync.Mutex

	// cursor is the last seq applied, nil for a head that has none.
	cursor    *int64
	sweepOwed bool

	// sweeping says the owed sweep has been handed to the cache and is not
	// yet known to have settled.
	sweeping bool

	// dirty is a cursor the throttle has not written yet; savedAt is when
	// the file was last written.
	dirty   bool
	savedAt time.Time

	// failing says whether the last save failed, and reportedAt when that
	// was last said out loud. Together they make the FIRST failure of a
	// run an Error and the rest throttled Warns — see [registryRunner.save].
	failing    bool
	reportedAt time.Time

	// reportEvery is [registryReportInterval] as a field, so a test can
	// separate "throttled" from "never happened".
	reportEvery time.Duration

	// The fields below are touched only from run's own goroutine.
	//
	// refusedSince is when the registry first refused the stream, having
	// not given it since; refusedSaid is when that was last said at Error.
	// refusedAfter and refusedEvery are how long a refusal lasts before it
	// is said and how often it is said again. See [registryRunner.refusal].
	refusedSince time.Time
	refusedSaid  time.Time
	refusedAfter time.Duration
	refusedEvery time.Duration
}

func newRegistryRunner(
	stream changeStream,
	worlds worldCache,
	path string,
) *registryRunner {
	return &registryRunner{
		stream:      stream,
		worlds:      worlds,
		path:        path,
		backoff:     registryReconnectDelay,
		backoffMax:  registryReconnectMax,
		saveEvery:   registrySaveInterval,
		reportEvery: registryReportInterval,

		refusedAfter: registryRefusedAfter,
		refusedEvery: registryRefusedEvery,
	}
}

// run follows the stream until ctx is cancelled. [registryRunner.restore] is
// the caller's move and is made BEFORE this one: see there for why it cannot
// be the first thing this goroutine does.
func (r *registryRunner) run(ctx context.Context) {
	wait := r.backoff

	registryFeedDownSince.Store(time.Now().UnixNano())

	following := make(chan struct{})

	go func() {
		defer close(following)

		r.follow(ctx)
	}()

	// Whatever happens, the file is written as the runner stops, throttle
	// or no throttle: the next thing to happen is a restart, and a head
	// that starts on a file a second old starts on Worlds a second old.
	defer func() {
		<-following

		r.mu.Lock()
		defer r.mu.Unlock()

		r.dirty = true
		r.savedAt = time.Time{}
		r.save()
	}()

	// The attempt made before its delay has run: see
	// [registryRunner.pause]. early is whether this outage has had its one,
	// and earlyAt when the last was made, in whichever outage.
	answered := r.worlds.WorldAnswered()
	early := false

	var earlyAt time.Time

	for ctx.Err() == nil {
		connected := false

		err := r.stream.Changes(ctx, r.cursor, registry.ChangeHandler{
			// A read answered before the request could go out says
			// nothing about what the request will meet.
			Asked: func() { drain(answered) },
			Connected: func() error {
				connected = true

				registryFeedDownSince.Store(0)
				r.given()
				r.worlds.FeedConnected(true)

				r.mu.Lock()
				defer r.mu.Unlock()

				r.sweep()

				// Entries for ids this head has no node for are
				// dropped here, which is at least as often as the
				// registry ends the stream.
				if r.nodes != nil {
					r.worlds.KeepWorlds(r.nodes())
				}

				// Persist recovery state even when no event moves the cursor.
				r.dirty = true
				r.save()

				return nil
			},
			Changed: func(c registry.Change) error {
				r.mu.Lock()
				defer r.mu.Unlock()

				return r.apply(c)
			},
			Line: r.worlds.FeedLine,
		})

		r.worlds.FeedConnected(false)

		if connected {
			registryFeedDownSince.Store(time.Now().UnixNano())
		}

		if ctx.Err() != nil {
			return
		}

		// Whatever ended the stream, the cursor the throttle was
		// holding is written now: the next thing to happen may be a
		// restart.
		r.mu.Lock()
		r.save()
		r.mu.Unlock()

		if connected {
			// The connection worked; whatever ended it, the next
			// attempt starts from the shortest wait again.
			wait = r.backoff
			early = false
		}

		if errors.Is(err, registry.ErrBehindHorizon) {
			// A cursor there was is a cursor worth retrying
			// without the wait; the reconnect asks for the tail
			// and cannot earn the same refusal. A cursor there was
			// NOT is Gentility refusing the tail itself, which is
			// a fault rather than a compaction, and reconnecting
			// on it in a tight loop would be this head hammering a
			// registry that is already unhappy.
			r.mu.Lock()
			retry := r.behindHorizon(err)
			r.mu.Unlock()

			if retry {
				continue
			}
		}

		r.report(err)
		r.refusal(err, connected)

		// One attempt in an outage may be made before its delay has
		// run, only when this one was not refused, and never within
		// backoffMax of the last such attempt: an outage ends when the
		// stream connects, and a stream that connects and ends over
		// and over is an outage each time.
		var cut <-chan struct{}
		if !early && time.Since(earlyAt) >= r.backoffMax && feedUnanswered(err, connected) {
			cut = answered
		}

		went, short := r.pause(ctx, jitter(wait), cut)
		if !went {
			return
		}

		if short {
			early = true
			earlyAt = time.Now()

			log.Info().Msg("the registry answered a read; asking for the change stream again before the delay has run")
		}

		wait = min(wait*2, r.backoffMax)
	}
}

// drain takes a signal that is waiting, if one is.
func drain(signal <-chan struct{}) {
	select {
	case <-signal:
	default:
	}
}

// follow writes the cache file when the cache says that what it holds has
// changed and no event said so: a read landed, a node was closed.
//
// # Why the file follows the reads
//
// An event writes the file with the node's last World and the mark that it
// is owed a read. If nothing wrote it again when the read landed, the file
// would hold the World from before the change until the next event or the
// next connect, which is up to the fifteen minutes the registry keeps a
// stream. A head restarted in that time would start on the World the read had
// already replaced, and if the registry could not then be asked it would
// serve it: a path taken away, and enforced as taken away, given back by a
// restart. So a landed read reaches the file within [registrySaveInterval],
// and so does a node being closed.
func (r *registryRunner) follow(ctx context.Context) {
	unsaved := r.worlds.WorldsUnsaved()

	var again <-chan time.Time

	for {
		select {
		case <-ctx.Done():
			return
		case <-unsaved:
		case <-again:
		}

		again = nil

		r.mu.Lock()
		r.dirty = true
		left := r.saveEvery - time.Since(r.savedAt)
		r.save()
		throttled := r.dirty && left > 0
		r.mu.Unlock()

		if throttled {
			again = time.After(left)
		}
	}
}

// apply advances after applying the event or recording a sweep obligation for
// an unusable event. A failed explicit removal retains its cursor for replay.
func (r *registryRunner) apply(c registry.Change) error {
	if c.Kind != "" && c.Kind != "world" && c.Kind != "removed" {
		r.deferSweep(c.Seq)
		return nil
	}

	// A change to a node the registry has not yet had registered: it has
	// no id on this head, so there is no node here for the event to be
	// about, and nothing was missed. When the node registers, the
	// registration answers with its World.
	if c.HeadNodeID == "" {
		log.Debug().Int64("seq", c.Seq).Msg("registry event names no node on this head; skipped")

		r.cursor = &c.Seq
		r.dirty = true
		r.save()

		return nil
	}

	nodeID, err := strconv.ParseUint(c.HeadNodeID, 10, 64)
	if err != nil {
		log.Warn().Err(err).Int64("seq", c.Seq).Msg("registry event has invalid node id; sweep owed")
		r.deferSweep(c.Seq)

		return nil
	}

	switch c.Kind {
	case "", "world":
		r.worlds.WorldChanged(types.NodeID(nodeID), c.WorldRevision)
	case "removed":
		if r.remove == nil {
			return errRegistryRemovalUnconfigured
		}

		err := r.remove(types.NodeID(nodeID))
		if err != nil {
			return err
		}
	}

	r.cursor = &c.Seq
	r.dirty = true
	r.save()

	return nil
}

func (r *registryRunner) deferSweep(seq int64) {
	r.sweepOwed = true
	r.sweeping = false
	r.cursor = &seq
	r.dirty = true
	r.save()
}

// sweep hands an owed sweep to the cache, once, and takes the obligation off
// when the cache says the registry has answered about every node.
//
// A head with no cursor owes one on every connect: it asked for the tail, so
// whatever happened between the last stream and this one was never sent to it.
// A sweep still unsettled from an earlier connect is left to run rather than
// started again, since every node in it is still marked and still being read.
func (r *registryRunner) sweep() {
	if r.cursor == nil {
		r.sweepOwed = true
		r.sweeping = false
	}

	r.settle()

	if !r.sweepOwed || r.sweeping {
		return
	}

	var nodes []types.NodeID
	if r.nodes != nil {
		nodes = r.nodes()
	}

	r.worlds.SweepWorlds(nodes)
	r.sweeping = true
}

// settle takes the sweep obligation off once the sweep handed to the cache
// has been answered in full.
func (r *registryRunner) settle() {
	if r.sweepOwed && r.sweeping && r.worlds.SweepSettled() {
		r.sweepOwed = false
		r.sweeping = false
		r.dirty = true
	}
}

// followRegistry wires the head to its registry and answers the runner that
// follows the change stream, not yet started. It is one function so that what
// [Headscale.Serve] runs is what a test of the wiring runs.
//
// The callbacks: a registration and a rotation are recorded before the head
// commits either (design §4 channels 3 and 4). They have a client of their
// own, because these are short calls made from inside an open database
// transaction and the deadline that belongs on them is nothing like the
// stream's.
//
// Every call either client makes is counted against what the head allows
// itself of the registry, beside the reads of Worlds:
// [mapper.Batcher.AdmitRegistryCall].
func (h *Headscale) followRegistry() *registryRunner {
	counted := registry.WithAdmission(h.mapBatcher.AdmitRegistryCall)

	h.state.SetRegistryHook(state.NewRegistryHook(
		registry.New(h.cfg.RegistryURL, h.cfg.RegistryBearer, counted),
		h.mapBatcher.SeedWorld,
	))

	runner := newRegistryRunner(
		registry.New(h.cfg.RegistryURL, h.cfg.RegistryBearer, counted),
		h.mapBatcher,
		h.cfg.RegistryCachePath,
	)
	runner.remove = h.deleteRegistryNode
	runner.nodes = h.registeredNodes

	// A World read answered "removed" is the registry saying what the
	// feed's removed event says, by another road.
	h.mapBatcher.OnWorldRemoved(func(id types.NodeID) {
		err := h.deleteRegistryNode(id)
		if err != nil {
			log.Warn().Err(err).Uint64("node.id", id.Uint64()).
				Msg("could not delete a node the registry says is removed; the feed or a sweep will try again")
		}
	})

	return runner
}

// deleteRegistryNode is shared by the DELETE API, the durable feed, and a
// World read answered that the node is removed. Removing held state and
// notifying the batcher happen only after durable deletion.
func (h *Headscale) deleteRegistryNode(id types.NodeID) error {
	if node, ok := h.state.GetNodeByID(id); ok {
		removed, err := h.state.DeleteNode(node)
		if err != nil {
			return err
		}

		h.mapBatcher.ForgetWorld(id)
		h.Change(removed)
	} else {
		h.mapBatcher.ForgetWorld(id)
		h.Change(change.NodeRemoved(id))
	}

	return nil
}

// registeredNodes is every node on this head, for a sweep to cover. A cursor
// below the compaction floor may have missed a removal while the node had no
// held World, so the sweep reads the registered nodes as well as the held ones.
func (h *Headscale) registeredNodes() []types.NodeID {
	nodes := h.state.ListNodes()
	ids := make([]types.NodeID, 0, nodes.Len())

	for _, node := range nodes.All() {
		ids = append(ids, node.ID())
	}

	return ids
}

// behindHorizon clears a cursor below what Gentility still holds: the events it
// missed no longer exist. It is cleared rather than reset to zero — every seq
// below the horizon is gone, so zero earns the same 410 forever — and the
// reconnect asks for the tail. The refresh that makes the head level again is
// the one the next Connected does, before it serves anything.
//
// It answers whether the reconnect may skip the backoff, which it may only
// when there was a cursor to spend. A 410 for a stream the head asked no
// cursor for is not a compaction and clearing nothing would not fix it.
func (r *registryRunner) behindHorizon(err error) bool {
	event := log.Warn()

	var behind *registry.BehindHorizonError
	if errors.As(err, &behind) {
		event = event.Int64("compaction.horizon", behind.CompactionHorizon)
	}

	if r.cursor == nil {
		event.Err(err).Msg("registry refused a stream the head asked no cursor for")

		return false
	}

	event.Int64("cursor", *r.cursor).
		Msg("registry cursor fell behind the compaction horizon; asking for the tail")

	r.cursor = nil
	r.sweepOwed = true
	r.sweeping = false
	r.dirty = true
	r.save()

	return true
}

// restore puts the last cache back before the first connection, so a head that
// boots to an unreachable Gentility has the netmaps it last rendered.
//
// It is called by the caller, synchronously, before [registryRunner.run] is
// started — not as run's own first statement. run is a goroutine, and the
// head starts listening at the same moment: a poll that arrives before the
// scheduler reaches this would be answered from an EMPTY cache. Which is a
// full round of on-demand fetches at best, and at worst — the boot into an
// unreachable Gentility this file is entirely about — a withheld map response
// for a node whose document is sitting on the disk unread.
//
// A cache it cannot read is a cold start rather than a failed one: everything
// in it can be asked for again, so the cost is one full round of on-demand
// fetches and never a boot.
func (r *registryRunner) restore() {
	cache, err := loadRegistryCache(r.path)
	if err != nil {
		log.Warn().Err(err).Str("path", r.path).
			Msg("registry cache unreadable; starting with no cursor and no cached worlds")

		return
	}

	r.cursor = cache.Cursor
	r.sweepOwed = cache.SweepOwed || cache.Cursor == nil
	r.worlds.LoadWorlds(cache.worldsByNodeID(), cache.marks())
}

// save writes the cursor and the cache, at most once every saveEvery. Called
// with mu held.
func (r *registryRunner) save() {
	if !r.dirty || time.Since(r.savedAt) < r.saveEvery {
		return
	}

	r.settle()

	worlds, marks := r.worlds.SnapshotWorlds()

	cache := registryCacheOf(worlds, marks, r.cursor)
	cache.SweepOwed = r.sweepOwed

	err := saveRegistryCache(r.path, cache)
	if err != nil {
		// Not fatal, and not retried here: the next event tries again,
		// and a head that never manages to write one is a head that
		// full-refreshes on its next boot.
		r.reportSaveFailure(err)

		return
	}

	r.failing = false
	r.dirty = false
	r.savedAt = time.Now()
}

// reportSaveFailure says a cache write failed, at the level the failure
// deserves.
//
// # Why the first one is an Error
//
// Nothing stops. The head serves, follows the stream and refreshes exactly as
// it did; what it silently loses is fail-static across a restart, coming back
// with no cursor and no documents and full-refreshing every node before it can
// serve any of them. On a large installation that is a slow, self-inflicted
// outage on every deploy, and its only symptom is this line. The usual cause
// is a bind-mounted state volume still owned by root — see the Dockerfile and
// docs/registry-mode.md — which is a five-second fix an operator will never
// make if it is reported at the level everything transient is reported at.
//
// # Why the rest are throttled warnings
//
// The cause does not change and the file is written once a second, so an
// unwritable volume would otherwise produce a log line per second forever:
// an alarm that fires continuously is one nobody reads. A save that then
// works clears the flag, so a LATER failure is a new fault and is an Error
// again rather than a continuation of the old one.
func (r *registryRunner) reportSaveFailure(err error) {
	if !r.failing {
		r.failing = true
		r.reportedAt = time.Now()

		log.Error().Err(err).Str("path", r.path).
			Msg("could not persist the registry cache; this head will full-refresh on every restart")

		return
	}

	if time.Since(r.reportedAt) < r.reportEvery {
		return
	}

	r.reportedAt = time.Now()

	log.Warn().Err(err).Str("path", r.path).Msg("could not persist the registry cache")
}

// report says what ended the stream, at the level the ending deserves. A clean
// end is the deadline Gentility sets on its own response (15 minutes) and is
// not news; an idle stream and an error are.
func (r *registryRunner) report(err error) {
	switch {
	case err == nil:
		log.Debug().Msg("registry change stream ended at its deadline; reconnecting")
	case errors.Is(err, registry.ErrStreamIdle):
		log.Warn().Err(err).Msg("registry change stream went idle; reconnecting")
	default:
		log.Warn().Err(err).Msg("registry change stream failed; reconnecting")
	}
}

// feedRefused says whether what ended an attempt at the stream was an answer:
// the registry, or whatever stands in its place, was there and did not give
// the stream. A connection nobody took and a stream that ended are not that.
func feedRefused(err error) bool {
	var status *registry.StatusError

	return errors.Is(err, registry.ErrRateLimited) ||
		errors.Is(err, registry.ErrUnauthorized) ||
		errors.As(err, &status)
}

// feedUnanswered says whether an attempt at the stream ended with no HTTP status
// to go by: no connection, a time-out before the headers, a failed TLS
// handshake, a reply that is not HTTP, redirects that lead nowhere. A status
// other than 200 is a refusal and is not that, and neither is this head
// declining to ask because its budget was spent.
func feedUnanswered(err error, connected bool) bool {
	return err != nil && !connected && !feedRefused(err) &&
		!errors.Is(err, registry.ErrBehindHorizon) &&
		!errors.Is(err, registry.ErrInvalidRequest) &&
		!errors.Is(err, registry.ErrBusy)
}

// refusal notes whether the registry is refusing the stream.
//
// # A refused stream is said out loud
//
// A head with no stream is told of no change. It goes on reading each World
// once a minute, but if the registry is refusing those reads as well, a node
// that changed keeps the World this head last held for as long as the
// refusals last: nothing names it, so no grace runs for it. Closing
// every node instead would turn a limiter's fault into a whole outage, and is
// not done. What is done is to say so, at Error, once the refusal has lasted
// [registryRefusedAfter] and again every [registryRefusedEvery], because an
// operator has to be the one to end it.
//
// A registry that is away is not this: the stream's ordinary Warn covers it,
// and nothing it would have said is being withheld by a registry that is up.
func (r *registryRunner) refusal(err error, connected bool) {
	if connected || !feedRefused(err) {
		r.refusedSince = time.Time{}
		r.refusedSaid = time.Time{}

		return
	}

	if r.refusedSince.IsZero() {
		r.refusedSince = time.Now()
	}
}

// given is the stream connecting: whatever refusal there was is over.
func (r *registryRunner) given() {
	if !r.refusedSaid.IsZero() {
		log.Info().
			Dur("refused.for", time.Since(r.refusedSince)).
			Msg("the registry gave the change stream again")
	}

	r.refusedSince = time.Time{}
	r.refusedSaid = time.Time{}
}

// refusalDue is how long until the refusal has to be said, and false when
// there is none to say.
func (r *registryRunner) refusalDue() (time.Duration, bool) {
	if r.refusedSince.IsZero() {
		return 0, false
	}

	at := r.refusedSince.Add(r.refusedAfter)
	if !r.refusedSaid.IsZero() {
		at = r.refusedSaid.Add(r.refusedEvery)
	}

	return max(time.Until(at), 0), true
}

// pause waits out the reconnect delay, and says a refusal that falls due
// inside it rather than when the next attempt happens to be made: the delay
// grows to a minute, and the line would be late by as much. It answers false
// when the head is stopping, and whether the wait was cut short.
//
// # The attempt made before its delay has run
//
// A read the registry answers says that the registry can be reached, and cut is
// how the runner hears of one. The delay ends there, and the stream is asked
// for after a wait of up to [registryEarlySpread], or when the delay would have
// run out if that is sooner.
//
// The caller hands cut over once in an outage, and only when the attempt was
// not refused; until an answer uses it, it is handed over again after each
// attempt that was not. It is nil otherwise, and after a stream that had
// connected. At most one delay is cut in each
// backoffMax, whatever the registry does, and every other delay is as long as
// it would have been: one that follows an early attempt is doubled from the
// one that was cut.
func (r *registryRunner) pause(ctx context.Context, d time.Duration, cut <-chan struct{}) (bool, bool) {
	for {
		due, refused := r.refusalDue()
		if !refused || due >= d {
			began := time.Now()

			went, short := sleep(ctx, d, cut)
			if !short {
				return went, false
			}

			went, _ = sleep(ctx, min(jitter(registryEarlySpread), d-time.Since(began)), nil)

			return went, true
		}

		// A refusal is being counted, so the attempt was refused and
		// there is no cut.
		if went, _ := sleep(ctx, due, nil); !went {
			return false, false
		}

		d -= due
		r.refusedSaid = time.Now()

		log.Error().
			Dur("refused.for", time.Since(r.refusedSince)).
			Msg("the registry is refusing the change stream; this head is told of no change, " +
				"and changes wait until the stream is given or each node is read")
	}
}

// jitter spreads reconnects so a Gentility coming back does not meet every
// head it serves at the same instant. Half the wait is kept rather than
// jittering the whole of it: full jitter can return a delay near zero, which
// is a reconnect storm with extra steps.
func jitter(d time.Duration) time.Duration {
	if d <= 0 {
		return 0
	}

	return d/2 + time.Duration(rand.Int64N(int64(d/2)+1))
}

// sleep waits, and answers whether the wait finished rather than the process
// shutting down, and whether cut ended it early. A nil cut ends nothing.
func sleep(ctx context.Context, d time.Duration, cut <-chan struct{}) (bool, bool) {
	timer := time.NewTimer(d)
	defer timer.Stop()

	select {
	case <-timer.C:
		return true, false
	case <-cut:
		return true, true
	case <-ctx.Done():
		return false, false
	}
}
