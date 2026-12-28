package hscontrol

import (
	"context"
	"errors"
	"math/rand/v2"
	"strconv"
	"time"

	"github.com/juanfont/headscale/hscontrol/registry"
	"github.com/juanfont/headscale/hscontrol/types"
	"github.com/juanfont/headscale/hscontrol/types/change"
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

	// registrySaveInterval throttles the cache file. The cursor moves once
	// per change, and a Gentility rendering a busy installation would
	// otherwise have every head writing its state volume per event.
	//
	// What a throttled write costs on a crash is a replay of at most a
	// second of the stream, and a replay is free: an event whose revision
	// the head already holds is read by nobody and wakes nobody.
	registrySaveInterval = time.Second

	// registryReportInterval throttles the REPORT of a cache that will not
	// save. The save itself is attempted every time; what is bounded here
	// is how often a head whose state volume is not writable says so, since
	// the cause never changes and the file is written once a second.
	registryReportInterval = time.Minute
)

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

	// FeedConnected is told when the stream connects and when it ends.
	FeedConnected(connected bool)

	// SnapshotWorlds and LoadWorlds are the two halves of the disk cache:
	// the Worlds held, and the revision wanted for every node named and
	// not yet read.
	SnapshotWorlds() (map[types.NodeID]*registry.World, map[types.NodeID]int64)
	LoadWorlds(worlds map[types.NodeID]*registry.World, changed map[types.NodeID]int64)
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

	// cursor is the last seq applied, nil for a head that has none. Every
	// field below here is touched only from run's own goroutine —
	// [registry.ChangeHandler] promises both callbacks are made on the
	// goroutine that called Changes — so none of them is locked.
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
	}
}

// run follows the stream until ctx is cancelled. [registryRunner.restore] is
// the caller's move and is made BEFORE this one: see there for why it cannot
// be the first thing this goroutine does.
func (r *registryRunner) run(ctx context.Context) {
	wait := r.backoff

	for ctx.Err() == nil {
		connected := false

		err := r.stream.Changes(ctx, r.cursor, registry.ChangeHandler{
			Connected: func() error {
				connected = true

				r.worlds.FeedConnected(true)
				r.sweep()

				// Persist recovery state even when no event moves the cursor.
				r.dirty = true
				r.save()

				return nil
			},
			Changed: r.apply,
		})

		r.worlds.FeedConnected(false)

		// Whatever ended the stream, the cursor the throttle was
		// holding is written now: the next thing to happen may be a
		// restart.
		r.save()

		if ctx.Err() != nil {
			return
		}

		if connected {
			// The connection worked; whatever ended it, the next
			// attempt starts from the shortest wait again.
			wait = r.backoff
		}

		if errors.Is(err, registry.ErrBehindHorizon) {
			// A cursor there was is a cursor worth retrying
			// without the wait; the reconnect asks for the tail
			// and cannot earn the same refusal. A cursor there was
			// NOT is Gentility refusing the tail itself, which is
			// a fault rather than a compaction, and reconnecting
			// on it in a tight loop would be this head hammering a
			// registry that is already unhappy.
			if r.behindHorizon(err) {
				continue
			}
		}

		r.report(err)

		if !sleep(ctx, jitter(wait)) {
			return
		}

		wait = min(wait*2, r.backoffMax)
	}
}

// apply advances after applying the event or recording a sweep obligation for
// an unusable event. A failed explicit removal retains its cursor for replay.
func (r *registryRunner) apply(c registry.Change) error {
	if c.Kind != "" && c.Kind != "world" && c.Kind != "removed" {
		r.deferSweep(c.Seq)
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
	r.worlds.LoadWorlds(cache.worldsByNodeID(), cache.changedByNodeID())
}

// save writes the cursor and the cache, at most once every saveEvery.
func (r *registryRunner) save() {
	if !r.dirty || time.Since(r.savedAt) < r.saveEvery {
		return
	}

	r.settle()

	worlds, changed := r.worlds.SnapshotWorlds()

	cache := registryCacheOf(worlds, changed, r.cursor)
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
// shutting down.
func sleep(ctx context.Context, d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()

	select {
	case <-timer.C:
		return true
	case <-ctx.Done():
		return false
	}
}
