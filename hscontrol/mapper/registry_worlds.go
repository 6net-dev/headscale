package mapper

import (
	"context"
	"errors"
	"net/netip"
	"reflect"
	"slices"
	"sync"
	"time"

	"github.com/juanfont/headscale/hscontrol/registry"
	"github.com/juanfont/headscale/hscontrol/types"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/rs/zerolog/log"
)

const (
	// registryReadTimeout bounds one read of one World. It is the read's
	// own: a map build that gives up waiting does not cancel it, because
	// the answer is still worth having when it arrives.
	registryReadTimeout = 3 * time.Second

	// defaultWorldTTL is how long a held World is believed without asking
	// again WHILE THE CHANGE STREAM IS DOWN. With the stream up it is the
	// stream that says a document moved and nothing is asked on a timer
	// but the audit; with it down, this is the floor under a head that
	// would otherwise serve, for good, a document that moved an hour ago.
	defaultWorldTTL = 60 * time.Second

	// worldReaders is how many Worlds are read at once. This is one head's
	// own reader pointed at one Gentility, and a head that opened a
	// connection per node would recover from a blip by causing an outage.
	worldReaders = 8

	// worldReadPace is the ceiling on every read that is not the first one
	// a change or a map build asks for: retries, the sweep, the audit and
	// the re-reads of a head whose stream is down all share it. Eight a
	// second, so a head refused everything asks 480 times a minute however
	// many nodes it holds.
	worldReadPace = time.Second / 8

	// A node whose read failed is asked about again after worldRetryFirst,
	// doubling to worldRetryMax. A node that has been closed is asked about
	// every worldRetryClosed, because every second it stays closed is a
	// second a device is cut off.
	worldRetryFirst  = 250 * time.Millisecond
	worldRetryMax    = 5 * time.Second
	worldRetryClosed = time.Second

	// worldProbeEvery is how often a head whose stream has just connected
	// asks for a World it already holds, until one is given. See
	// [worldStore.failed] for what that answer is needed for.
	worldProbeEvery = 5 * time.Second

	// missedEventWait is how long the head waits for the stream to name a
	// difference the audit found before it calls the event missed.
	missedEventWait = 30 * time.Second
)

// Why a World was read. One of these labels every read the head makes, which
// is the whole of the answer to "why is this head asking so much".
const (
	readChange = "change" // the change stream named the node
	readDemand = "demand" // a map build needed a World the head had never verified
	readRetry  = "retry"  // an earlier read of it failed
	readSweep  = "sweep"  // the head (re)started or lost its place in the stream
	readAudit  = "audit"  // the hourly check that no event was missed
	readTTL    = "ttl"    // the stream is down and the World is a minute old
	readProbe  = "probe"  // the stream has just connected; is the registry giving Worlds
)

const prometheusNamespace = "headscale"

var (
	registryWorldReads = promauto.NewCounterVec(prometheus.CounterOpts{
		Namespace: prometheusNamespace,
		Name:      "registry_world_reads_total",
		Help:      "total count of world reads made of the registry, by why and by how it answered",
	}, []string{"reason", "result"})

	registryWorldsUnread = promauto.NewGauge(prometheus.GaugeOpts{
		Namespace: prometheusNamespace,
		Name:      "registry_worlds_unread",
		Help:      "nodes the change stream has named whose world has not been read since",
	})

	registryWorldsClosed = promauto.NewGauge(prometheus.GaugeOpts{
		Namespace: prometheusNamespace,
		Name:      "registry_worlds_closed",
		Help:      "nodes served no peers and no filters because the registry refused their changed world past the grace",
	})

	registryMissedEvents = promauto.NewCounter(prometheus.CounterOpts{
		Namespace: prometheusNamespace,
		Name:      "registry_missed_events_total",
		Help:      "total count of world changes the audit found that the change stream never named",
	})
)

// readResult is how one read was answered.
type readResult int

const (
	// readGave: a World this head can enforce.
	readGave readResult = iota

	// readNone: the registry's own answer that there is no World here to
	// serve. Unknown, nothing rendered, removed, or a shape this head
	// cannot enforce. Definite, and acted on at once.
	readNone

	// readRefused: the registry answered, and the answer was "not now" in
	// its own words: a 429.
	readRefused

	// readFaulted: something answered with a status that is not an answer
	// about the node — a 5xx, a 410, a 404 in nobody's words. It may be the
	// registry failing, and it may be whatever stands in front of a
	// registry that is not there.
	readFaulted

	// readUnreached: nothing answered. A refused connection, a timeout, a
	// body cut off.
	readUnreached
)

func (r readResult) String() string {
	switch r {
	case readGave:
		return "world"
	case readNone:
		return "none"
	case readRefused:
		return "refused"
	case readFaulted:
		return "faulted"
	case readUnreached:
		return "unreached"
	default:
		return "unknown"
	}
}

func classifyRead(err error) readResult {
	var status *registry.StatusError

	switch {
	case err == nil:
		return readGave
	case answered(err):
		return readNone
	case errors.Is(err, registry.ErrRateLimited):
		return readRefused
	case errors.As(err, &status),
		errors.Is(err, registry.ErrUnauthorized),
		errors.Is(err, registry.ErrInvalidRequest):
		return readFaulted
	default:
		return readUnreached
	}
}

// answered says whether an error is Gentility's own answer that there is no
// World to serve for a node, rather than a failure to hear one. The two call
// for opposite handling, so the distinction is named once.
func answered(err error) bool {
	return errors.Is(err, registry.ErrUnknownNode) ||
		errors.Is(err, registry.ErrRemoved) ||
		errors.Is(err, registry.ErrNotRendered) ||
		errors.Is(err, errUnsupportedWorld)
}

// errNoDocument is a read that reported success and carried nothing.
var errNoDocument = errors.New("registry: world read returned no document")

// worldEntry is what the head holds about one node's World.
type worldEntry struct {
	// world is the last document the registry gave for the node, and nil
	// for a node it never gave one for.
	world *registry.World

	// none is the registry's own answer that there is no World here. The
	// last document is kept beside it, because a node told it has nothing
	// still has to be told so under its own addresses.
	none error

	// err is what the last failed read said, for the message of a map that
	// has to be withheld.
	err error

	// asked is when the registry last answered or failed to answer about
	// this node.
	asked time.Time

	// named: the change stream named the node, and no read that covers the
	// event has been answered. namedAt orders the latest event against the
	// reads; wanted is the revision it named, zero when it named none;
	// since is when the node was first named.
	named   bool
	namedAt uint64
	wanted  int64
	since   time.Time

	// seen is the last revision the stream named for the node, zero until
	// it has named one. See [worldEntry.replayed].
	seen int64

	// unverified: the document came off the disk, or a sweep asked for
	// every node to be read again, and no read begun since has been
	// answered. swept is the sweep's own mark, which is what
	// [worldStore.sweepSettled] counts.
	unverified   bool
	unverifiedAt uint64
	swept        bool

	// attempts is how many reads have failed since the node last owed one,
	// and next is when it may be asked about again.
	attempts int
	next     time.Time

	// refused is how long the registry is known to have been there and not
	// giving this node's changed World; counted is the last time it said
	// so, zero while it cannot be told to be there. closed is the grace
	// run out. See [worldStore.failed].
	refused  time.Duration
	counted  time.Time
	closed   bool
	closedAt time.Time

	// audited is when the audit found a document the stream had not named,
	// and auditedFrom the revision held before. See [worldStore.missed].
	audited     time.Time
	auditedFrom int64

	// flight is the read in progress, if there is one. There is never a
	// second.
	flight *worldFlight
}

// owes says whether the node is waiting on a read: named by the stream,
// unverified, or never read at all.
func (e *worldEntry) owes() bool {
	return e.named || e.unverified || (e.world == nil && e.none == nil)
}

// replayed says whether an event names nothing the head does not hold: a
// revision no higher than the World held and no lower than the last one the
// stream named. That is an event the stream sent again, or one that arrived
// after a read had already carried what it announces.
//
// A revision BELOW the last one named is not that. Revisions only rise, so a
// stream that steps back is a registry that was restored to an earlier state,
// and what it now holds at a lower number is not what the head read at a
// higher one. Such an event is read. For a node the stream has not named yet,
// only the very revision held is taken to be a replay.
func (e *worldEntry) replayed(revision int64) bool {
	if revision <= 0 || e.world == nil || e.none != nil {
		return false
	}

	floor := e.seen
	if floor == 0 {
		floor = e.world.Revision
	}

	return revision >= floor && revision <= e.world.Revision
}

// demands says whether a map build should wait for a read of this node
// rather than serve what is held: only for a document that has never been
// verified and has not yet been asked about. That one wait is the ready gate —
// nothing off the disk, and nothing held across a gap in the stream, is served
// as it stands while the registry can be asked. Once the asking has failed the
// node is served as last seen and the paced retries carry on.
func (e *worldEntry) demands() bool {
	return e.attempts == 0 && (e.unverified || (e.world == nil && e.none == nil))
}

// unserved says whether the node has nothing to be served and may yet: no
// World was ever held, and the registry's answer was that there is none, short
// of the node being removed.
func (e *worldEntry) unserved() bool {
	return e.world == nil && e.none != nil && !errors.Is(e.none, registry.ErrRemoved)
}

// worldFlight is one read in progress. seq orders it against the events and
// sweeps that mark a node stale: a read that began after a mark covers it.
type worldFlight struct {
	seq  uint64
	done chan struct{}
}

// worldView is one node's World as a map build may use it.
type worldView struct {
	world  *registry.World
	none   error
	err    error
	closed bool
}

// worldStore is the head's copy of every node's World, and the one reader
// that keeps it current.
//
// # Reads follow the change stream
//
// A map is built from what is held and asks the registry nothing. The stream
// names a node when its World changes; the store reads that node once, and
// when the read lands it wakes the node, and wakes the nodes that can see it
// if what they see of it moved. A replayed or duplicate event, one whose
// revision is already held, reads nothing.
//
// The exceptions are reads the stream cannot stand in for: a node the head
// holds no verified World for is read when a map first needs it; every node is
// read again, paced, after a (re)start or a gap in the stream; every node is
// read once an hour, paced, to find an event that was missed; and with the
// stream down every held World is read again once a minute old, paced.
//
// # A refused read keeps the last World, for a while
//
// When a read fails the node is served as last seen and asked about again,
// backing off, under the pace every retry shares. That is all that happens to
// a node the stream has not named. A node the stream HAS named is known to be
// stale, and what is stale may be a withdrawal: it keeps its last World only
// for as long as the registry cannot be told to be there, plus the grace. See
// [worldStore.failed].
type worldStore struct {
	source worldSource
	now    func() time.Time

	// ttl and audit are how old a held World may grow before it is asked
	// about again with the stream down and with it up. grace is how long a
	// named node the registry is refusing keeps its last World; zero never
	// closes one. pace is [worldReadPace].
	ttl   time.Duration
	audit time.Duration
	grace time.Duration
	pace  time.Duration

	// wake has the maps of these nodes built again, and is set before the
	// store is used. It is called with no lock held.
	wake func(nodes []types.NodeID)

	// slots bounds the reads in progress to [worldReaders], and reads
	// counts them, started and not yet finished with.
	slots chan struct{}
	reads sync.WaitGroup

	mu      sync.Mutex
	entries map[types.NodeID]*worldEntry

	// seq numbers the flights, events and sweeps in the order they happen.
	seq uint64

	// feedUp is whether the change stream is connected, feedAt when it last
	// connected, and gives whether any World read has been answered since.
	feedUp bool
	feedAt time.Time
	gives  bool

	// paced is when the last paced read was started; probed the last probe.
	paced  time.Time
	probed time.Time

	// removed deletes a node the registry says is removed. It is called
	// with no lock held.
	removed func(nodeID types.NodeID)

	stopped bool
}

func newWorldStore(source worldSource) *worldStore {
	return &worldStore{
		source:  source,
		now:     time.Now,
		ttl:     defaultWorldTTL,
		audit:   types.DefaultRegistryAuditInterval,
		grace:   types.DefaultRegistryRefusedWorldGrace,
		pace:    worldReadPace,
		slots:   make(chan struct{}, worldReaders),
		entries: make(map[types.NodeID]*worldEntry),
	}
}

// view is one node's World for a map build that shows it to another node,
// waiting up to wait for a read only where [worldEntry.demands] says the build
// should.
func (s *worldStore) view(nodeID types.NodeID, wait time.Duration) worldView {
	return s.look(nodeID, wait, false)
}

// own is a node's World for its own map. It is [worldStore.view] and one read
// more: a node with nothing to be served, whose only answer so far is that the
// registry has no World for it, is asked about again when its map is, and no
// more often than every [worldRetryMax].
//
// That node's device is being refused its map and asks again every few
// seconds. What it is waiting for is a World rendered for the first time, and
// whether it gets one should not rest on the stream naming it.
func (s *worldStore) own(nodeID types.NodeID, wait time.Duration) worldView {
	return s.look(nodeID, wait, true)
}

func (s *worldStore) look(nodeID types.NodeID, wait time.Duration, again bool) worldView {
	s.mu.Lock()

	var flight *worldFlight

	e := s.entries[nodeID]

	switch {
	case e == nil || e.demands():
		flight = s.fly(nodeID, readDemand)
	case again && e.unserved() && s.now().Sub(e.asked) >= worldRetryMax:
		flight = s.fly(nodeID, readDemand)
	}

	s.mu.Unlock()

	if flight != nil {
		timer := time.NewTimer(wait)

		select {
		case <-flight.done:
		case <-timer.C:
		}

		timer.Stop()
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	e = s.entries[nodeID]
	if e == nil {
		return worldView{}
	}

	return worldView{world: e.world, none: e.none, err: e.err, closed: e.closed}
}

// fly starts a read of one node, or returns the one already in progress.
// Called with the lock held.
func (s *worldStore) fly(nodeID types.NodeID, reason string) *worldFlight {
	e := s.entries[nodeID]
	if e == nil {
		e = &worldEntry{}
		s.entries[nodeID] = e
	}

	if e.flight != nil {
		return e.flight
	}

	s.seq++
	e.flight = &worldFlight{seq: s.seq, done: make(chan struct{})}

	s.reads.Add(1)

	go s.read(nodeID, e.flight, reason)

	return e.flight
}

func (s *worldStore) read(nodeID types.NodeID, flight *worldFlight, reason string) {
	defer s.reads.Done()

	s.slots <- struct{}{}

	ctx, cancel := context.WithTimeout(context.Background(), registryReadTimeout)
	world, err := s.source.World(ctx, registry.NodeID(nodeID.Uint64()))

	cancel()

	<-s.slots

	switch {
	case err != nil:
	case world == nil:
		err = errNoDocument
	default:
		err = supportedWorld(world)
	}

	wakes, remove := s.settle(nodeID, flight, world, err, reason)

	close(flight.done)

	if remove != nil {
		remove(nodeID)
	}

	if len(wakes) > 0 && s.wake != nil {
		s.wake(wakes)
	}
}

// settle records what one read said. It answers which nodes' maps have to be
// built again, and what to delete the node with if the registry said it is
// removed. Both are nil once the store has stopped.
func (s *worldStore) settle(
	nodeID types.NodeID,
	flight *worldFlight,
	world *registry.World,
	err error,
	reason string,
) ([]types.NodeID, func(types.NodeID)) {
	s.mu.Lock()
	defer s.mu.Unlock()

	result := classifyRead(err)
	registryWorldReads.WithLabelValues(reason, result.String()).Inc()

	// A node forgotten while it was being read stays forgotten: the answer
	// is about a node the head no longer has.
	e := s.entries[nodeID]
	if e == nil || e.flight != flight {
		return nil, nil
	}

	e.flight = nil

	now := s.now()
	e.asked = now

	var wakes []types.NodeID

	switch result {
	case readGave:
		wakes = s.gave(nodeID, e, flight, world, reason, now)
	case readNone:
		wakes = s.gaveNone(nodeID, e, flight, err, reason, now)
	case readRefused, readFaulted, readUnreached:
		wakes = s.failed(nodeID, e, err, result, now)
	}

	// An event or a sweep that arrived while this read was in progress may
	// not be covered by its answer. That is a first read still owed, so it
	// is made at once rather than left to the pace.
	if result == readGave || result == readNone {
		switch {
		case e.named:
			s.fly(nodeID, readChange)
		case e.unverified:
			s.fly(nodeID, readSweep)
		}
	}

	if s.stopped {
		return nil, nil
	}

	if errors.Is(err, registry.ErrRemoved) {
		return wakes, s.removed
	}

	return wakes, nil
}

// gave records a World the registry gave.
func (s *worldStore) gave(
	nodeID types.NodeID,
	e *worldEntry,
	flight *worldFlight,
	world *registry.World,
	reason string,
	now time.Time,
) []types.NodeID {
	if s.feedUp {
		s.gives = true
	}

	last := e.world
	if e.none != nil {
		last = nil
	}

	same := last != nil && reflect.DeepEqual(last, world)

	if last != nil && world.Revision < last.Revision {
		// The registry's answer stands: it is the authority, and a
		// revision that went backwards is a registry that was restored.
		log.Warn().
			Uint64("node.id", nodeID.Uint64()).
			Int64("world.revision", world.Revision).
			Int64("world.revision.held", last.Revision).
			Msg("the registry answered an older world revision than the head held; serving the registry's")
	}

	s.noteAudit(e, reason, !same, revisionOf(last), now)

	switch {
	case e.closed:
		log.Info().
			Uint64("node.id", nodeID.Uint64()).
			Int64("world.revision", world.Revision).
			Int64("world.revision.wanted", e.wanted).
			Dur("closed.for", now.Sub(e.closedAt)).
			Dur("unread.for", now.Sub(e.since)).
			Msg("the registry gave the world of a closed node; opening it again")
	case e.attempts > 0:
		log.Info().
			Uint64("node.id", nodeID.Uint64()).
			Int64("world.revision", world.Revision).
			Int("attempts", e.attempts+1).
			Msg("registry world read after failing")
	}

	// Whether a map may have been built without this node, or with it
	// refused: one that failed to be read, or one the registry said was
	// not there.
	wasMissing := last == nil && (e.none != nil || e.attempts > 0)
	wasClosed := e.closed

	e.world = world
	e.none = nil
	e.err = nil
	s.clear(e, flight, world.Revision)

	var wakes []types.NodeID

	if !same || wasClosed {
		wakes = append(wakes, nodeID)
	}

	// The nodes that can see this one are woken only when what they are
	// shown of it moved. A first read at a cold start wakes nobody: the
	// build that needed the document waited for it.
	if wasMissing || (last != nil && shownToPeers(last, world)) {
		wakes = append(wakes, s.viewers(nodeID, last, world)...)
	}

	return wakes
}

// gaveNone records the registry's own answer that there is no World here. It
// is acted on at once: the node is served nothing and its peers stop being
// told about it, with no grace, because nothing about the answer is in doubt.
func (s *worldStore) gaveNone(
	nodeID types.NodeID,
	e *worldEntry,
	flight *worldFlight,
	err error,
	reason string,
	now time.Time,
) []types.NodeID {
	if s.feedUp {
		s.gives = true
	}

	hadWorld := e.world != nil && e.none == nil
	last := e.world

	s.noteAudit(e, reason, hadWorld, revisionOf(last), now)

	if hadWorld || e.err != nil || e.attempts > 0 {
		log.Info().
			Err(err).
			Uint64("node.id", nodeID.Uint64()).
			Msg("the registry has no world for the node; serving it nothing")
	}

	e.none = err
	e.err = nil

	if errors.Is(err, registry.ErrRemoved) {
		e.world = nil
	}

	s.clear(e, flight, 0)

	if !hadWorld {
		return nil
	}

	return append([]types.NodeID{nodeID}, s.viewers(nodeID, last, nil)...)
}

// clear takes off an entry every mark the answered read covers. A read that
// began after an event covers it, whatever revision it carried; one that
// began before covers it only by carrying at least the revision the event
// named. A sweep is covered only by a read that began after it.
func (s *worldStore) clear(e *worldEntry, flight *worldFlight, revision int64) {
	if e.named && (flight.seq > e.namedAt || (e.wanted > 0 && revision >= e.wanted)) {
		e.named = false
		e.wanted = 0
		e.since = time.Time{}
	}

	if e.unverified && flight.seq > e.unverifiedAt {
		e.unverified = false
		e.swept = false
	}

	e.attempts = 0
	e.next = time.Time{}
	e.refused = 0
	e.counted = time.Time{}
	e.closed = false
	e.closedAt = time.Time{}
}

// failed records a read that gave nothing, and decides what the node is
// served meanwhile.
//
// # The grace counts only while the registry is there
//
// A node the stream has named keeps its last World through the grace, and is
// then CLOSED: served its own addresses and names with no peers and no
// filters, until the read lands. What is being bounded is how long a withdrawn
// path can go on carrying because the registry would not say so.
//
// But a registry that is being restarted is not refusing anything, and a head
// that closed nodes on every deploy would be the outage. So the grace runs
// only across time the registry is known to be there and not giving:
//
//   - A 429 is the registry's own word, and always counts.
//   - Any other status ([readFaulted]) counts only while the change stream is
//     connected AND some World read has been answered since it connected. A
//     registry that is starting slowly may accept the stream and answer 503
//     to every read; until it has given one World it has not shown that it is
//     giving them. [worldProbeEvery] is the read that finds that out on a
//     quiet head.
//   - A read nothing answered never counts: a refused connection and a
//     timeout are what a registry that is away looks like, and the stream's
//     idle watchdog takes a minute to notice one that went without saying so.
//
// The clock is paused, not reset, by a failure that does not count, and the
// time between two that do is taken to have been refusal throughout. It is
// only moved by attempts, so a node is closed by a refused read made at or
// after the grace's end and never by a timer: a node waiting its turn under
// the pace is not being refused.
func (s *worldStore) failed(
	nodeID types.NodeID,
	e *worldEntry,
	err error,
	result readResult,
	now time.Time,
) []types.NodeID {
	// A World that was believed and could not be checked is still
	// believed, and is checked again when it has aged as far again.
	if !e.owes() {
		log.Debug().Err(err).Uint64("node.id", nodeID.Uint64()).
			Msg("registry world check failed; keeping the world as held")

		return nil
	}

	e.err = err
	e.attempts++

	if e.attempts == 1 {
		log.Warn().
			Err(err).
			Uint64("node.id", nodeID.Uint64()).
			Bool("named", e.named).
			Int64("world.revision.wanted", e.wanted).
			Msg("registry world read failed; serving the node as last seen and asking again")
	}

	e.next = now.Add(retryDelay(e.attempts, e.closed))

	if s.grace <= 0 || !e.named || e.world == nil || e.none != nil {
		return nil
	}

	counts := result == readRefused || (result == readFaulted && s.feedUp && s.gives)
	if !counts {
		e.counted = time.Time{}

		return nil
	}

	if !e.counted.IsZero() {
		e.refused += now.Sub(e.counted)
	}

	e.counted = now

	if e.closed {
		return nil
	}

	if e.refused < s.grace {
		// Ask again as the grace ends rather than a backoff later, so
		// the close is not late by whatever the backoff had reached.
		if end := now.Add(s.grace - e.refused); end.Before(e.next) {
			e.next = end
		}

		return nil
	}

	e.closed = true
	e.closedAt = now
	e.next = now.Add(worldRetryClosed)

	log.Warn().
		Err(err).
		Uint64("node.id", nodeID.Uint64()).
		Int64("world.revision.wanted", e.wanted).
		Dur("refused.for", e.refused).
		Dur("unread.for", now.Sub(e.since)).
		Msg("the registry has refused a changed world past the grace; " +
			"the node is closed until it is read")

	return []types.NodeID{nodeID}
}

// retryDelay is how long after its n-th failure a node is asked about again.
func retryDelay(attempts int, closed bool) time.Duration {
	limit := worldRetryMax
	if closed {
		limit = worldRetryClosed
	}

	delay := worldRetryFirst
	for range attempts - 1 {
		delay *= 2
		if delay >= limit {
			break
		}
	}

	return min(delay, limit)
}

// noteAudit notes a difference a check found in a World the head believed: one
// the stream had not named. It is not yet called missed — the event may be a
// moment behind the document. See [worldStore.missed].
func (s *worldStore) noteAudit(e *worldEntry, reason string, differs bool, from int64, now time.Time) {
	if !differs || e.owes() || !s.feedUp || (reason != readAudit && reason != readProbe) {
		return
	}

	e.audited = now
	e.auditedFrom = from
}

// missed reports a difference the audit found that the stream has had
// [missedEventWait] to name and has not. The audit has already put it right;
// this is the alarm that the stream is losing events. Called with the lock
// held.
func (s *worldStore) missed(nodeID types.NodeID, e *worldEntry, now time.Time) {
	if e.audited.IsZero() || !s.feedUp {
		return
	}

	since := e.audited
	if s.feedAt.After(since) {
		since = s.feedAt
	}

	if now.Sub(since) < missedEventWait {
		return
	}

	e.audited = time.Time{}

	registryMissedEvents.Inc()

	log.Error().
		Uint64("node.id", nodeID.Uint64()).
		Int64("world.revision", revisionOf(e.world)).
		Int64("world.revision.before", e.auditedFrom).
		Msg("the audit found a world change the change stream never named; " +
			"the head has read it, and the stream is losing events")
}

func revisionOf(world *registry.World) int64 {
	if world == nil {
		return 0
	}

	return world.Revision
}

// shownToPeers says whether what a peer is shown of a node differs between
// two of its Worlds: its addresses, its names and the domain they are under.
// Filters are not in it — they decide what the node itself sees.
func shownToPeers(a, b *registry.World) bool {
	return !slices.Equal(a.Addresses, b.Addresses) ||
		!slices.Equal(a.Names, b.Names) ||
		a.BaseDomain != b.BaseDomain
}

// viewers is every other node whose own World names one of these Worlds'
// addresses in a filter: the nodes whose maps show this one. Called with the
// lock held.
func (s *worldStore) viewers(nodeID types.NodeID, worlds ...*registry.World) []types.NodeID {
	shown := map[netip.Addr]bool{}

	for _, world := range worlds {
		if world == nil {
			continue
		}

		for _, own := range world.Addresses {
			if addr, err := netip.ParseAddr(own); err == nil { //nolint:noinlineerr
				shown[addr] = true
			}
		}
	}

	if len(shown) == 0 {
		return nil
	}

	var out []types.NodeID

	for id, e := range s.entries {
		if id == nodeID || e.world == nil || e.none != nil {
			continue
		}

		if namesAny(e.world, shown) {
			out = append(out, id)
		}
	}

	slices.Sort(out)

	return out
}

func namesAny(world *registry.World, shown map[netip.Addr]bool) bool {
	for _, filter := range world.Filters {
		for _, prefix := range []string{filter.Src, filter.Dst} {
			if parsed, err := netip.ParsePrefix(prefix); err == nil && shown[parsed.Addr()] { //nolint:noinlineerr
				return true
			}
		}
	}

	return false
}

// changed is the change stream naming a node. An event that names nothing the
// head does not hold is a replay and reads nothing; see [worldEntry.replayed].
// Anything else marks the node and reads it, once: the document is kept until
// the read lands.
func (s *worldStore) changed(nodeID types.NodeID, revision int64) {
	s.mu.Lock()
	defer s.mu.Unlock()

	e := s.entries[nodeID]
	if e == nil {
		e = &worldEntry{}
		s.entries[nodeID] = e
	}

	replayed := e.replayed(revision)

	if revision > 0 {
		if e.seen > revision {
			log.Warn().
				Uint64("node.id", nodeID.Uint64()).
				Int64("world.revision", revision).
				Int64("world.revision.named", e.seen).
				Msg("the change stream named an older world revision than it had named before; reading the node")

			// Whatever was being waited for was a revision of the
			// state the registry no longer holds.
			e.wanted = 0
		}

		e.seen = revision
	}

	if replayed {
		// The stream has caught up with something the audit found.
		if !e.audited.IsZero() && revision > e.auditedFrom {
			e.audited = time.Time{}
		}

		return
	}

	s.seq++

	if !e.named {
		e.named = true
		e.since = s.now()
	}

	e.namedAt = s.seq

	// An event that names no revision is covered only by a read that
	// begins after it, so it forgets whatever revision was being waited on.
	if revision == 0 {
		e.wanted = 0
	} else {
		e.wanted = max(e.wanted, revision)
	}

	// A node already failing stays with its paced retries: an event is a
	// first read, and a stream of them must not become a stream of reads
	// of a node the registry is refusing.
	if e.flight == nil && e.attempts == 0 {
		s.fly(nodeID, readChange)
	}
}

// seed holds a World the head was GIVEN rather than read: the registration
// callback answers with one. It came from the registry a moment ago, so it is
// believed as a read would be.
func (s *worldStore) seed(nodeID types.NodeID, world *registry.World) {
	s.mu.Lock()
	defer s.mu.Unlock()

	e := s.entries[nodeID]
	if e == nil {
		e = &worldEntry{}
		s.entries[nodeID] = e
	}

	s.seq++

	e.world = world
	e.none = nil
	e.err = nil
	e.asked = s.now()
	s.clear(e, &worldFlight{seq: s.seq}, world.Revision)
}

// forget drops everything held about a node the head has deleted. A read of
// it in progress is discarded when it lands.
func (s *worldStore) forget(nodeID types.NodeID) {
	s.mu.Lock()
	defer s.mu.Unlock()

	delete(s.entries, nodeID)
}

// sweep marks every node held, and every node named, as owing a read: the
// head has lost its place in the stream and cannot say which of them moved.
// Nothing is read here. A map build waits for the read of a node it needs,
// once, and the rest are read under the pace.
func (s *worldStore) sweep(nodes []types.NodeID) {
	s.mu.Lock()
	defer s.mu.Unlock()

	for _, nodeID := range nodes {
		if s.entries[nodeID] == nil {
			s.entries[nodeID] = &worldEntry{}
		}
	}

	s.seq++

	now := s.now()

	for _, e := range s.entries {
		e.unverified = true
		e.unverifiedAt = s.seq
		e.swept = true

		// A named node that is failing keeps its backoff; every other
		// node is asked about afresh.
		if !e.named {
			e.attempts = 0
			e.next = now
		}
	}
}

// sweepSettled says whether every node the last sweep marked has since been
// answered about.
func (s *worldStore) sweepSettled() bool {
	s.mu.Lock()
	defer s.mu.Unlock()

	for _, e := range s.entries {
		if e.swept {
			return false
		}
	}

	return true
}

// feedConnected is told whenever the change stream connects or ends. On a
// connect the nodes still named are asked about first: whatever kept their
// reads from landing may have ended with the outage that dropped the stream.
func (s *worldStore) feedConnected(connected bool) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.feedUp == connected {
		return
	}

	s.feedUp = connected
	if !connected {
		return
	}

	now := s.now()

	s.gives = false
	s.feedAt = now

	for _, e := range s.entries {
		if e.named {
			e.next = now
		}
	}
}

// snapshot is what the runner persists: every World held, and the revision
// wanted for every node the stream has named and the head has not read.
func (s *worldStore) snapshot() (map[types.NodeID]*registry.World, map[types.NodeID]int64) {
	s.mu.Lock()
	defer s.mu.Unlock()

	worlds := make(map[types.NodeID]*registry.World, len(s.entries))
	changed := map[types.NodeID]int64{}

	for nodeID, e := range s.entries {
		// A World the registry has since said is not there is not
		// written down: off the disk it would be served as last seen.
		if e.world != nil && e.none == nil {
			worlds[nodeID] = e.world
		}

		if e.named {
			changed[nodeID] = e.wanted
		}
	}

	return worlds, changed
}

// load seeds the store from disk at boot. Every document is UNVERIFIED: the
// head has not spoken to the registry on this run, so each is read before it
// is served and stands as it is only if that read fails. A node the last run
// knew to be changed and unread is named again, so the grace applies to it.
func (s *worldStore) load(worlds map[types.NodeID]*registry.World, changed map[types.NodeID]int64) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.seq++

	for nodeID, world := range worlds {
		if world == nil {
			continue
		}

		s.entries[nodeID] = &worldEntry{world: world, unverified: true, unverifiedAt: s.seq}
	}

	now := s.now()

	for nodeID, revision := range changed {
		e := s.entries[nodeID]
		if e == nil {
			e = &worldEntry{}
			s.entries[nodeID] = e
		}

		e.named = true
		e.namedAt = s.seq
		e.wanted = revision
		e.since = now
	}
}

// candidate is the entry that has waited longest for one kind of paced read.
type candidate struct {
	e  *worldEntry
	id types.NodeID
	at time.Time
}

// offer takes an entry as the candidate if it has waited longer than the one
// held: by time and then by id, so that which node is asked about does not
// depend on the order a map is walked in.
func (c *candidate) offer(e *worldEntry, id types.NodeID, at time.Time) {
	if c.e == nil || at.Before(c.at) || (at.Equal(c.at) && id < c.id) {
		c.e, c.id, c.at = e, id, at
	}
}

// pump starts at most one paced read, and never sooner than [worldReadPace]
// after the last. It is every read that is not a first one: in the order a
// named node whose retry is due, the probe, a node never verified, and a World
// old enough to check.
func (s *worldStore) pump() {
	s.mu.Lock()
	defer s.mu.Unlock()

	now := s.now()

	named, owed, old, held := s.survey(now)

	if !s.paced.IsZero() && now.Sub(s.paced) < s.pace {
		return
	}

	nodeID, reason := s.pick(named, owed, old, held, now)
	if reason == "" {
		return
	}

	// Keep the phase of a steady run, so a late tick does not make the
	// pace slower than it says; start afresh after an idle stretch, so an
	// idle stretch does not buy a burst.
	if s.paced.IsZero() || now.Sub(s.paced) >= 2*s.pace {
		s.paced = now
	} else {
		s.paced = s.paced.Add(s.pace)
	}

	s.fly(nodeID, reason)
}

// survey walks every entry once: it sets the gauges, reports a missed event
// that has waited long enough, and answers the longest-waiting candidate for
// each kind of paced read. named is a node the stream named whose retry is
// due; owed a node never verified whose turn has come; old a World of an age
// to check again; held any World at all, which is what the probe asks for.
// Called with the lock held.
func (s *worldStore) survey(now time.Time) (candidate, candidate, candidate, candidate) {
	age := s.ttl
	if s.feedUp {
		age = s.audit
	}

	var (
		named, owed, old, held candidate
		unread, closed         float64
	)

	for nodeID, e := range s.entries {
		if e.named {
			unread++
		}

		if e.closed {
			closed++
		}

		s.missed(nodeID, e, now)

		if e.flight != nil {
			continue
		}

		switch {
		case e.named:
			if !e.next.After(now) {
				named.offer(e, nodeID, e.next)
			}
		case e.owes():
			if !e.next.After(now) {
				owed.offer(e, nodeID, e.next)
			}
		default:
			if age > 0 && now.Sub(e.asked) >= age {
				old.offer(e, nodeID, e.asked)
			}

			if e.world != nil && e.none == nil {
				held.offer(e, nodeID, e.asked)
			}
		}
	}

	registryWorldsUnread.Set(unread)
	registryWorldsClosed.Set(closed)

	return named, owed, old, held
}

// pick answers which node the next paced read is of and why, and an empty
// reason when there is none to make. Called with the lock held.
func (s *worldStore) pick(named, owed, old, held candidate, now time.Time) (types.NodeID, string) {
	switch {
	case named.e != nil:
		return named.id, readRetry
	case held.e != nil && s.feedUp && !s.gives && now.Sub(s.probed) >= worldProbeEvery:
		s.probed = now

		return held.id, readProbe
	case owed.e != nil && owed.e.attempts > 0:
		return owed.id, readRetry
	case owed.e != nil:
		return owed.id, readSweep
	case old.e != nil && s.feedUp:
		return old.id, readAudit
	case old.e != nil:
		return old.id, readTTL
	default:
		return 0, ""
	}
}

// run pumps until done is closed.
func (s *worldStore) run(done <-chan struct{}) {
	ticker := time.NewTicker(s.pace / 2)
	defer ticker.Stop()

	for {
		select {
		case <-done:
			s.mu.Lock()
			s.stopped = true
			s.mu.Unlock()

			return
		case <-ticker.C:
			s.pump()
		}
	}
}

// closedWorld is a node's World with every path taken out of it: its own
// addresses, names and relays, no peers and no filters.
func closedWorld(world *registry.World) *registry.World {
	closed := *world
	closed.Filters = nil

	return &closed
}
