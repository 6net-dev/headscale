package mapper

import (
	"context"
	"errors"
	"fmt"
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

	// worldReadPace is how often a read is made from the queue, at the
	// default [types.DefaultRegistryReadRate]: retries, the sweep, the
	// audit, the re-reads of a head whose stream is down, and every first
	// read the budget had nothing for. Eight a second, so a head refused
	// everything asks 480 times a minute however many nodes it holds.
	worldReadPace = time.Second / types.DefaultRegistryReadRate

	// A node whose read failed is asked about again after worldRetryFirst,
	// doubling to worldRetryMax. A node that has been closed is asked about
	// after worldRetryClosed, because every second it stays closed is a
	// second a device is cut off, and then at twice the wait each time it
	// is refused again, up to worldRetryClosedMax: a registry that goes on
	// refusing is not helped by being asked the same thing every second,
	// and the reads are wanted for the nodes named since.
	worldRetryFirst     = 250 * time.Millisecond
	worldRetryMax       = 5 * time.Second
	worldRetryClosed    = time.Second
	worldRetryClosedMax = 30 * time.Second

	// worldRefusalGap is the most that the wait between two refused reads
	// counts for. It is as long as a node that is named and unread waits
	// to be asked about again, so refusals that come one after another
	// count in full, and two that are far apart, on a head that asked
	// nothing in between, count this and no more: the head's own waiting
	// is not the registry refusing.
	worldRefusalGap = worldRetryMax

	// A node the registry has rendered nothing for is asked about again
	// when its device asks, after worldRetryMax and then at twice the wait
	// each time, up to worldUnservedMax, whatever the answer was.
	worldUnservedMax = time.Minute

	// unusableSaidEvery is how often one node's unusable answer is said at
	// Error.
	unusableSaidEvery = time.Minute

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

	// readUnusable: the registry answered 200, and what it sent is not a
	// World for this node: a body this head cannot decode, one past the
	// size a document may be, or another node's World. The registry is
	// there, by its own 200, and is not giving this node's World.
	readUnusable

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
	case readUnusable:
		return "unusable"
	case readUnreached:
		return "unreached"
	default:
		return "unknown"
	}
}

func classifyRead(err error) readResult {
	var (
		status *registry.StatusError
		body   *registry.BodyError
	)

	switch {
	case err == nil:
		return readGave
	case answered(err):
		return readNone
	case errors.Is(err, registry.ErrRateLimited):
		return readRefused
	case errors.As(err, &body), errors.Is(err, errWorldOfAnotherNode), errors.Is(err, errNoDocument):
		return readUnusable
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

// errWorldOfAnotherNode is a World that names a node other than the one it
// was asked for. Filed under the node asked for, it would be one node served
// another's addresses and paths.
var errWorldOfAnotherNode = errors.New("registry: the world given is another node's")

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
	//
	// base is the store's count of refusal ([worldStore.refusedSoFar]) as
	// it stood when the node was named: the registry refusing the head's
	// reads at all counts against every node named and unread, from when
	// it was named. shutTries is how many reads have failed since it was
	// closed.
	refused   time.Duration
	counted   time.Time
	base      time.Duration
	closed    bool
	closedAt  time.Time
	shutTries int

	// faulted: the node's own last read was answered, and not about the
	// node: a 5xx, or a 200 that is not its World. hurried: since it was
	// last read it has been asked about early once, because the registry
	// gave another node's World. See [worldStore.heard].
	faulted bool
	hurried bool

	// asks is how many times in a row the registry has been asked about
	// this node while it had nothing to be served, and askAt when a map
	// build may next ask. See [worldEntry.unserved].
	asks  int
	askAt time.Time

	// saidUnusable is when an unusable answer about the node was last said
	// at Error.
	saidUnusable time.Time

	// audited is when the audit found a document the stream had not named,
	// and auditedFrom the revision held before. See [worldStore.missed].
	audited     time.Time
	auditedFrom int64

	// demanded is when a map build needed a read of this node and the
	// budget had none to give: a device is waiting on it. It is taken off
	// when the registry is next asked about the node.
	demanded time.Time

	// missed: a map was built for a node that may see this one, with
	// nothing held to show of it. When a World for it lands, the nodes
	// that can see it are built again. See [worldStore.look].
	missed bool

	// placed orders the World a registration handed over against the
	// reads: a read that began before it is not an answer about it. See
	// [worldStore.seed].
	placed uint64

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
	return e.world == nil && e.unanswered()
}

// unanswered says whether the registry's last word on the node was that it
// has no World for it, short of the node being removed: unknown, nothing
// rendered, or a shape this head cannot enforce.
//
// That answer is acted on at once and is not the end of it. A node unknown
// today is rendered tomorrow, and the stream is what should say so; but a
// node that was served and is now served nothing is a device cut off, and it
// is not left to the stream alone, or to the audit an hour later. It is asked
// about again after [worldRetryMax], then at twice the wait each time up to
// [worldUnservedMax], from the same budget as every other read: by the queue
// when the head holds a World it was once given for the node, and when the
// node's own device asks for its map otherwise.
func (e *worldEntry) unanswered() bool {
	return e.none != nil && !errors.Is(e.none, registry.ErrRemoved)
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
	// closes one.
	ttl   time.Duration
	audit time.Duration
	grace time.Duration

	// Every read the head makes of a World is paid for from one budget:
	// burst reads held, one more every pace. credit is what is held now, as
	// the time it took to earn, and filled is when it was last brought up
	// to date. See [worldStore.spend].
	pace   time.Duration
	burst  int
	credit time.Duration
	filled time.Time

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

	// feedUp is whether the change stream is connected, and feedAt when it
	// last connected. line is whether the stream has said anything, a
	// keepalive included, since the last fault that was counted as a
	// refusal; see [worldStore.failed].
	feedUp bool
	feedAt time.Time
	line   bool

	// refusedTotal is how long, in all, the registry is known to have been
	// there and refusing this head's reads: the time between one refused
	// read and the next, with nothing else heard in between. refusedAt is
	// the last read it refused, zero once anything else has been heard.
	// refusing is whether it has refused any read since it last gave one.
	// See [worldStore.failed].
	refusedTotal time.Duration
	refusedAt    time.Time
	refusing     bool

	// paced is when the last read from the queue was started. turn counts
	// those reads, and is what shares them out between the kinds of node
	// waiting; see [worldStore.pick].
	paced time.Time
	turn  uint64

	// waiting is whether the queue had a node to read when it was last
	// looked at; see [worldStore.spend].
	waiting bool

	// flying is how many reads have been started and have not been heard
	// from, and unsent how many of those have yet to be given one of the
	// [worldReaders]: paid for, and not yet asked of the registry. See
	// [worldStore.refill] and [worldStore.step].
	flying int
	unsent int

	// calls is how many calls that are not reads of a World are waiting
	// for the budget, and yield whether the next read it earns is the
	// queue's because a call took the last. See [worldStore.admit].
	calls int
	yield bool
	sleep func(ctx context.Context, d time.Duration) error

	// unsaved is signalled when what [worldStore.snapshot] answers has
	// changed, for the runner to write the cache file.
	unsaved chan struct{}

	// answered is signalled when the registry answers a read while the
	// change stream is down: the registry is there, whatever the stream's
	// last attempt met. See [Batcher.WorldAnswered].
	answered chan struct{}

	// removed deletes a node the registry says is removed. It is called
	// with no lock held.
	removed func(nodeID types.NodeID)

	stopped bool
}

func newWorldStore(source worldSource) *worldStore {
	s := &worldStore{
		source:   source,
		now:      time.Now,
		ttl:      defaultWorldTTL,
		audit:    types.DefaultRegistryAuditInterval,
		grace:    types.DefaultRegistryRefusedWorldGrace,
		slots:    make(chan struct{}, worldReaders),
		entries:  make(map[types.NodeID]*worldEntry),
		unsaved:  make(chan struct{}, 1),
		answered: make(chan struct{}, 1),
		sleep:    sleepFor,
	}
	s.budget(types.DefaultRegistryReadBurst, types.DefaultRegistryReadRate)

	return s
}

// budget sets what the head may ask of the registry: burst reads at once, and
// rate a second from then on. The budget starts full. It is set before the
// store is used.
func (s *worldStore) budget(burst, rate int) {
	s.pace = time.Second / time.Duration(rate)
	s.burst = burst
	s.credit = time.Duration(burst) * s.pace
	s.filled = time.Time{}
}

// spend takes one read out of the budget and says whether there was one.
//
// # One budget for every read
//
// The registry answers one head a set number of times a minute and refuses it
// after that, and a refusal is not free: it starts the grace for the node it
// was about. A head that asked as fast as events arrived could empty the
// registry's allowance by itself — three thousand nodes renamed at once is
// three thousand reads — and then close its own nodes on the refusals it had
// earned.
//
// So every read of a World is paid for here, the first read an event or a map
// build asks for included. While the budget holds a read, a first read is made
// at once. When it does not, the node waits in the queue [worldStore.pump]
// reads from, one read a pace, and is not refused anything meanwhile. The head
// therefore never asks more than burst + rate a second, and the two are set
// below what the registry gives it.
//
// atOnce is a first read asking to be made now rather than from the queue.
// While nodes are waiting in the queue it is given a read only if one is left
// over for the queue's next: the read the budget earns each pace belongs to
// whoever has waited longest, and a node named this instant is not that. And
// while they are waiting with every reader busy it is given none: the queue is
// not starting reads then ([worldStore.step]), and first reads that went on
// starting would keep the readers busy and the queue waiting for good.
//
// Called with the lock held.
func (s *worldStore) spend(now time.Time, atOnce bool) bool {
	s.refill(now)

	// A call that is not a read goes ahead of the reads: see
	// [worldStore.admit]. The queue's read goes ahead of it only when a
	// call took the read before.
	if s.calls > 0 && (atOnce || !s.yield) {
		return false
	}

	if atOnce && s.waiting && s.flying >= worldReaders {
		return false
	}

	needed := s.pace
	if atOnce && s.waiting {
		needed += s.pace
	}

	if s.credit < needed {
		return false
	}

	s.credit -= s.pace

	if !atOnce {
		s.yield = false
	}

	return true
}

// refill brings the budget up to date. Called with the lock held.
//
// # A read is paid for when it is started, and held when it is sent
//
// A read is paid for when it is started and reaches the registry when one of
// the [worldReaders] is free, which for a registry that answers is the same
// moment. For one that has stopped answering it is not: each reader waits out
// [registryReadTimeout], and the reads started behind them wait with what was
// paid for them. If the budget went on filling meanwhile, the head would hold
// a full budget and a pile of reads besides, and send both the moment the
// registry answered again.
//
// So a read that is paid for and not yet sent still has its place in the
// budget: the budget fills only as far as burst less those. What the head can
// send at once is then never more than burst, whatever the registry has been
// doing, and the queue adds nothing to the pile at all ([worldStore.step]).
func (s *worldStore) refill(now time.Time) {
	if !s.filled.IsZero() {
		s.credit = min(s.credit+now.Sub(s.filled), time.Duration(s.burst-s.unsent)*s.pace)
	}

	s.filled = now
}

// admit waits until the budget has a read to spare and spends it on a call
// that is not a read of a World: a registration, a key rotation, the change
// stream's own request.
//
// # Every call is in the budget
//
// The budget is for every call the head makes of the registry, not for its
// reads alone. A head that paid for its reads here and made its other calls
// beside them would ask more than its settings say whenever many devices
// enrolled at once, and would be refused reads for it.
//
// So those calls are paid for here too, and go ahead of the reads: a device is
// waiting on a registration with a connection held open, and the change
// stream is what tells the head there is anything to read. While the budget
// holds more than the one it is spending, a call is made at once, whatever is
// waiting in the queue: the queue's next read is still there for it. They do
// not take every read, though. A call that takes the last the budget held,
// with a node waiting in the queue, leaves the next read it earns to the
// queue, and so on turn about, so that devices enrolling one after another
// cannot hold back the read of a node whose access was taken away.
//
// It returns the context's error if the wait ends first, and the caller says
// what that means to whoever asked.
func (s *worldStore) admit(ctx context.Context) error {
	s.mu.Lock()
	s.calls++

	defer func() {
		s.calls--
		s.mu.Unlock()
	}()

	for {
		s.refill(s.now())

		if s.credit >= s.pace && (!s.yield || !s.waiting) {
			s.credit -= s.pace
			s.yield = s.waiting && s.credit < s.pace

			return nil
		}

		// Until the budget has earned a read; or, with one in hand that
		// is the queue's, until the queue has had the time to take it.
		wait := max(s.pace-s.credit, s.pace/4)

		s.mu.Unlock()
		err := s.sleep(ctx, wait)
		s.mu.Lock()

		if err != nil {
			return err
		}
	}
}

// sleepFor waits out d, or returns the context's error if that comes first.
func sleepFor(ctx context.Context, d time.Duration) error {
	timer := time.NewTimer(d)
	defer timer.Stop()

	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

// view is one node's World for a map build that shows it to another node,
// waiting up to wait for a read only where [worldEntry.demands] says the build
// should and the budget has a read for it.
func (s *worldStore) view(nodeID types.NodeID, wait time.Duration) worldView {
	return s.look(nodeID, wait, false)
}

// own is a node's World for its own map. It is [worldStore.view] and one read
// more: a node with nothing to be served, whose only answer so far is that the
// registry has no World for it, is asked about again when its map is.
//
// That node's device is being refused its map and asks again every few
// seconds. What it is waiting for is a World rendered for the first time, and
// whether it gets one should not rest on the stream naming it. But how often
// the registry is asked is not left to the device: the first time again after
// [worldRetryMax], then at twice the wait each time, up to [worldUnservedMax],
// whether the registry answered or refused; and from the same budget as every
// other read.
func (s *worldStore) own(nodeID types.NodeID, wait time.Duration) worldView {
	return s.look(nodeID, wait, true)
}

func (s *worldStore) look(nodeID types.NodeID, wait time.Duration, again bool) worldView {
	s.mu.Lock()

	var flight *worldFlight

	e := s.entries[nodeID]
	now := s.now()

	if e == nil || e.demands() || (again && e.unserved() && !now.Before(e.askAt)) {
		switch {
		case e != nil && e.flight != nil:
			flight = e.flight
		case s.spend(now, true):
			flight = s.fly(nodeID, readDemand)
		default:
			// Nothing to read it with now. The build is served what
			// is held, and the node goes to the front of the queue's
			// nodes that are not closed: a device is waiting on it.
			if e == nil {
				e = &worldEntry{}
				s.entries[nodeID] = e
			}

			if e.demanded.IsZero() {
				e.demanded = now
			}
		}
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

	// A map that shows this node to another is about to be built with
	// nothing to show of it: the read was not answered inside the wait, or
	// there was nothing to make it with. Whoever can see the node is built
	// again when a World for it lands; see [worldStore.gave].
	if !again && e.world == nil && e.none == nil {
		e.missed = true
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

	s.flying++
	s.unsent++

	s.reads.Add(1)

	go s.read(nodeID, e.flight, reason)

	return e.flight
}

func (s *worldStore) read(nodeID types.NodeID, flight *worldFlight, reason string) {
	defer s.reads.Done()

	s.slots <- struct{}{}

	s.mu.Lock()
	s.unsent--
	s.mu.Unlock()

	ctx, cancel := context.WithTimeout(context.Background(), registryReadTimeout)
	world, err := s.source.World(ctx, registry.NodeID(nodeID.Uint64()))

	cancel()

	<-s.slots

	switch {
	case err != nil:
	case world == nil:
		err = errNoDocument
	case world.HeadNodeID != registry.NodeID(nodeID.Uint64()):
		err = fmt.Errorf("%w: asked for node %d, given %q", errWorldOfAnotherNode, nodeID, world.HeadNodeID)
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

	s.flying--

	now := s.now()
	counts := s.heard(result, now)

	// A node forgotten while it was being read stays forgotten: the answer
	// is about a node the head no longer has.
	e := s.entries[nodeID]
	if e == nil || e.flight != flight {
		return nil, nil
	}

	e.flight = nil
	e.demanded = time.Time{}
	e.asked = now

	var wakes []types.NodeID

	switch {
	case (result == readGave || result == readNone) && flight.seq < e.placed:
		// The registry handed the head a World for this node after
		// this read began, so what the read says is from before it and
		// may be older. It is not held, and the node is read again.
		s.seq++
		e.unverified = true
		e.unverifiedAt = s.seq

		log.Debug().
			Uint64("node.id", nodeID.Uint64()).
			Msg("a world read began before the registry handed over the world held; reading the node again")
	case result == readGave:
		wakes = s.gave(nodeID, e, flight, world, reason, now)
	case result == readNone:
		wakes = s.gaveNone(nodeID, e, flight, err, reason, now)
	default:
		wakes = s.failed(nodeID, e, err, result, counts, now)
	}

	// A node the registry says it has no World for is asked about again,
	// each time later than the last, until it is given one or is removed:
	// see [worldEntry.unanswered].
	if e.unanswered() {
		e.asks++
		e.askAt = now.Add(min(worldRetryMax<<min(e.asks-1, 4), worldUnservedMax))
	} else {
		e.asks = 0
		e.askAt = time.Time{}
	}

	// An event or a sweep that arrived while this read was in progress may
	// not be covered by its answer. That is a first read still owed, so it
	// is made at once if the budget has it, and from the queue if not.
	if (result == readGave || result == readNone) && (e.named || e.unverified) && s.spend(now, true) {
		if e.named {
			s.fly(nodeID, readChange)
		} else {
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

// heard records what one answer says about the registry itself, whichever node
// it was about, and answers whether it counts as the registry being there and
// refusing. See [worldStore.failed] for what counts and why.
//
// Called with the lock held.
func (s *worldStore) heard(result readResult, now time.Time) bool {
	switch result {
	case readGave, readNone:
		// The registry is giving again. A closed node has been waiting
		// out a backoff that was for a registry that refused, so each is
		// asked about now, and its backoff starts again.
		//
		// That is for a node whose own last read was refused with a 429,
		// or not answered, or never made: what kept it closed was the
		// registry not giving, and now it gives. A node whose own last
		// read was answered with a fault is another matter. The registry
		// giving another node's World says little about this one, which
		// may be failing for itself alone; and on a head where some node
		// is read every second, starting its backoff again at each of
		// those would be asking about it every second for as long as it
		// fails. It is asked about early once, and keeps its backoff.
		if s.refusing {
			for _, e := range s.entries {
				switch {
				case !e.closed:
				case !e.faulted:
					e.next = now
					e.shutTries = 0
				case !e.hurried:
					e.hurried = true

					if now.Before(e.next) {
						e.next = now
					}
				}
			}
		}

		s.refusing = false
		s.heardOther()

		// With the stream down a read answered is the registry being
		// back, and whoever follows the stream is told. It never
		// waits: one signal says it.
		if !s.feedUp {
			select {
			case s.answered <- struct{}{}:
			default:
			}
		}

		return false
	case readRefused:
	case readFaulted, readUnusable:
		// Something answered, and it may not have been the registry.
		// It is taken to be the registry only if the stream has said
		// something since the last such answer was counted. One that
		// is not counted says nothing either way: it is not added,
		// and it does not end the stretch.
		if !s.line {
			return false
		}

		s.line = false
	case readUnreached:
		s.heardOther()

		return false
	}

	// Never less than nothing: the time of the last one may have been read
	// from the file, and the clock may have been set back since.
	if !s.refusedAt.IsZero() {
		s.refusedTotal += max(0, min(now.Sub(s.refusedAt), worldRefusalGap))
	}

	s.refusedAt = now
	s.refusing = true

	// What is counted against the nodes that are named has changed, and
	// that is written down: see [worldStore.snapshot].
	s.touch()

	return true
}

// streamLine is told of every line the change stream delivers, keepalives
// included: the registry is there.
func (s *worldStore) streamLine() {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.line = true
}

// heardOther ends the stretch of refusal being counted: the time since the
// last refused read is not added. A node named during that time was given a
// base that had it added, and is put back. Called with the lock held.
func (s *worldStore) heardOther() {
	if s.refusedAt.IsZero() {
		return
	}

	s.refusedAt = time.Time{}

	for _, e := range s.entries {
		e.base = min(e.base, s.refusedTotal)
	}

	// The stretch is over, and the file must not say it is still open.
	s.touch()
}

// refusedSoFar is the head's count of refusal as a node named now takes it for
// its base: what has been counted, and the time since the last refused read,
// which is counted if the next thing heard is a refusal and must not be
// counted against a node that was not yet named for it. Called with the lock
// held.
func (s *worldStore) refusedSoFar(now time.Time) time.Duration {
	if s.refusedAt.IsZero() {
		return s.refusedTotal
	}

	return s.refusedTotal + min(now.Sub(s.refusedAt), worldRefusalGap)
}

// refusedFor is how long the registry is known to have been there and not
// giving this node's changed World: by refusing the node's own reads, or by
// refusing the head's reads since the node was named, whichever is the
// longer. Called with the lock held.
func (s *worldStore) refusedFor(e *worldEntry) time.Duration {
	return max(e.refused, s.refusedTotal-e.base)
}

// shut closes a node whose grace has run out. Called with the lock held.
func (s *worldStore) shut(nodeID types.NodeID, e *worldEntry, now time.Time, err error) {
	refused := s.refusedFor(e)

	e.closed = true
	e.closedAt = now
	e.shutTries = 0
	e.next = now.Add(worldRetryClosed)

	log.Warn().
		Err(err).
		Uint64("node.id", nodeID.Uint64()).
		Int64("world.revision.wanted", e.wanted).
		Dur("refused.for", refused).
		Dur("unread.for", now.Sub(e.since)).
		Msg("the registry has refused a changed world past the grace; " +
			"the node is closed until it is read")

	s.touch()
}

// touch says that what [worldStore.snapshot] answers has changed. Called with
// the lock held; it never waits.
func (s *worldStore) touch() {
	select {
	case s.unsaved <- struct{}{}:
	default:
	}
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
	wasMissing := last == nil && (e.none != nil || e.attempts > 0 || e.missed)
	wasClosed := e.closed

	e.missed = false

	if !same || e.named || e.closed {
		s.touch()
	}

	e.world = world
	e.none = nil
	e.err = nil
	s.clear(e, flight, world.Revision)

	var wakes []types.NodeID

	if !same || wasClosed {
		wakes = append(wakes, nodeID)
	}

	// The nodes that can see this one are woken only when what they are
	// shown of it moved. A first read at a cold start wakes nobody when the
	// build that needed the document waited for it; when a build went
	// ahead without it, every node that can see this one is built again,
	// which is as many nodes as its World's addresses are named to.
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
	hadWorld := e.world != nil && e.none == nil
	last := e.world

	s.noteAudit(e, reason, hadWorld, revisionOf(last), now)

	if hadWorld || e.err != nil || e.attempts > 0 {
		log.Info().
			Err(err).
			Uint64("node.id", nodeID.Uint64()).
			Msg("the registry has no world for the node; serving it nothing")
	}

	if hadWorld || e.named || e.closed {
		s.touch()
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
	e.base = s.refusedTotal
	e.closed = false
	e.closedAt = time.Time{}
	e.shutTries = 0
	e.faulted = false
	e.hurried = false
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
//   - Anything else that is not an answer about the node — a 5xx, a 410, a 404
//     in nobody's words ([readFaulted]), or a 200 that is not this node's
//     World ([readUnusable]) — may be the registry failing, and may be
//     whatever stands in front of a registry that has gone. It counts only if
//     the change stream has said something, a keepalive included, since the
//     last such answer was counted: the stream is the registry's own voice,
//     and a registry that has died behind a proxy stops speaking on it while
//     the proxy goes on answering reads. One fault is counted for each line of
//     the stream, so a registry that is alive and failing closes a node more
//     slowly than one that says 429, and one that has died closes none.
//   - A read nothing answered never counts: a refused connection and a
//     timeout are what a registry that is away looks like.
//
// What is counted is the time between one read that counts and the next, and
// no more than [worldRefusalGap] of it: a node is asked about again within
// that, so refusals that follow one another count in full, and two refusals
// with the head's own waiting between them count as little as if they had
// followed. The count is paused, not reset, by a registry that is away. It is
// only moved by attempts, so a node is closed by a refused read made at or
// after the grace's end and never by a timer: a node waiting its turn in the
// queue while the registry answers is not being refused.
//
// # Whose refusal counts
//
// Two clocks run, and a node is closed by whichever reaches the grace first
// ([worldStore.refusedFor]).
//
// One is the node's own: the time between refusals of its own reads. That is
// the registry giving other nodes and not this one.
//
// The other is the head's: the time between one refusal of ANY read and the
// next, with nothing else heard in between ([worldStore.heard]). It counts
// against every node named and unread, from when it was named, whether or not
// that node has been asked about. A registry that refuses everything gets
// asked about only as many nodes as the budget reaches, and a node named
// behind them would otherwise never be asked, never be refused, and never be
// closed.
//
// An answer in between is not counted and takes nothing off. So a head working
// through its own queue, with nothing refused, counts nothing; one whose reads
// are mostly answered counts next to nothing, because a refusal with answers
// either side of it adds no time; and one that is refused nearly everything
// counts nearly all of it, whatever the odd answer says. A count that started
// again at every answer would be put off for good by a registry that gave one
// read in thirty seconds.
//
// # A restart is not an answer, and not a refusal either
//
// What has been counted against a node is written to the disk with the nodes
// that are closed ([worldStore.snapshot]), so a head that starts again does
// not hand the grace out afresh: a node part-way through it starts where it
// was, and one past it starts closed. The time the head was down is not
// counted, any more than time it spends not asking is, with one exception:
// see [worldStore.load].
func (s *worldStore) failed(
	nodeID types.NodeID,
	e *worldEntry,
	err error,
	result readResult,
	counts bool,
	now time.Time,
) []types.NodeID {
	if result == readUnusable && (e.saidUnusable.IsZero() || now.Sub(e.saidUnusable) >= unusableSaidEvery) {
		e.saidUnusable = now

		event := log.Error().Err(err).Uint64("node.id", nodeID.Uint64())

		var body *registry.BodyError
		if errors.As(err, &body) {
			event = event.Int("body.bytes", body.Size)
		}

		event.Msg("the registry answered 200 with what is not this node's world; " +
			"serving the node as last seen and asking again")
	}

	// A World that was believed and could not be checked is still
	// believed, and is checked again when it has aged as far again.
	if !e.owes() {
		log.Debug().Err(err).Uint64("node.id", nodeID.Uint64()).
			Msg("registry world check failed; keeping the world as held")

		return nil
	}

	e.err = err
	e.attempts++

	// See [worldStore.heard]: what the node's own last read said decides
	// whether another node's answer starts its backoff again.
	e.faulted = result == readFaulted || result == readUnusable

	if e.attempts == 1 {
		log.Warn().
			Err(err).
			Uint64("node.id", nodeID.Uint64()).
			Bool("named", e.named).
			Int64("world.revision.wanted", e.wanted).
			Msg("registry world read failed; serving the node as last seen and asking again")
	}

	if e.closed {
		e.shutTries++
		e.next = now.Add(min(worldRetryClosed<<min(e.shutTries, 5), worldRetryClosedMax))
	} else {
		e.next = now.Add(retryDelay(e.attempts))
	}

	if s.grace <= 0 || !e.named || e.world == nil || e.none != nil {
		return nil
	}

	if !counts {
		// A registry that is away pauses the node's count. A fault that
		// was not counted leaves it as it is.
		if result == readUnreached && !e.counted.IsZero() {
			e.counted = time.Time{}

			s.touch()
		}

		return nil
	}

	if !e.counted.IsZero() {
		e.refused += max(0, min(now.Sub(e.counted), worldRefusalGap))
	}

	e.counted = now

	if e.closed {
		return nil
	}

	refused := s.refusedFor(e)

	if refused < s.grace {
		// Ask again as the grace ends rather than a backoff later, so
		// the close is not late by whatever the backoff had reached.
		if end := now.Add(s.grace - refused); end.Before(e.next) {
			e.next = end
		}

		return nil
	}

	s.shut(nodeID, e, now, err)

	return []types.NodeID{nodeID}
}

// retryDelay is how long after its n-th failure a node is asked about again.
func retryDelay(attempts int) time.Duration {
	delay := worldRetryFirst
	for range attempts - 1 {
		delay *= 2
		if delay >= worldRetryMax {
			break
		}
	}

	return min(delay, worldRetryMax)
}

// noteAudit notes a difference a check found in a World the head believed: one
// the stream had not named. It is not yet called missed — the event may be a
// moment behind the document. See [worldStore.missed].
func (s *worldStore) noteAudit(e *worldEntry, reason string, differs bool, from int64, now time.Time) {
	if !differs || e.owes() || !s.feedUp || reason != readAudit {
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

	// A node named again keeps the place it has in the queue, and the
	// refusal counted against it.
	if !e.named {
		e.named = true
		e.since = s.now()
		e.base = s.refusedSoFar(e.since)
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
	// of a node the registry is refusing. A first read the budget has
	// nothing for is made from the queue, in its turn.
	if e.flight == nil && e.attempts == 0 && !e.closed && s.spend(s.now(), true) {
		s.fly(nodeID, readChange)
	}

	s.touch()
}

// seed holds a World the head was GIVEN rather than read: the registration
// callback answers with one. It came from the registry a moment ago, so it is
// believed as a read would be.
func (s *worldStore) seed(nodeID types.NodeID, world *registry.World) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if world == nil || world.HeadNodeID != registry.NodeID(nodeID.Uint64()) {
		log.Error().
			Uint64("node.id", nodeID.Uint64()).
			Msg("the registry answered a registration with what is not this node's world; it is not held")

		return
	}

	e := s.entries[nodeID]
	if e == nil {
		e = &worldEntry{}
		s.entries[nodeID] = e
	}

	// What the stream named is still owed. A World handed over at a lower
	// revision than the one being waited for is not what the event
	// announced, and taking it would also take the mark off: the node is
	// left as it is held, and as it is owed.
	if e.named && e.wanted > world.Revision {
		log.Info().
			Uint64("node.id", nodeID.Uint64()).
			Int64("world.revision", world.Revision).
			Int64("world.revision.wanted", e.wanted).
			Msg("the registry answered a registration with an older world than the change stream named; waiting for the read")

		return
	}

	s.seq++

	e.world = world
	e.none = nil
	e.err = nil
	e.asked = s.now()
	e.placed = s.seq
	s.clear(e, &worldFlight{seq: s.seq}, world.Revision)
	s.touch()
}

// forget drops everything held about a node the head has deleted. A read of
// it in progress is discarded when it lands.
func (s *worldStore) forget(nodeID types.NodeID) {
	s.mu.Lock()
	defer s.mu.Unlock()

	delete(s.entries, nodeID)
	s.touch()
}

// keep drops what is held about every node that is not one of these and that
// the head holds no World for. The stream can name an id this head has no
// node for, and the registry's answer about it ("unknown", "removed") is kept
// like any other; without this, such entries are kept for ever.
func (s *worldStore) keep(nodes []types.NodeID) {
	known := make(map[types.NodeID]bool, len(nodes))
	for _, nodeID := range nodes {
		known[nodeID] = true
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	for nodeID, e := range s.entries {
		if !known[nodeID] && e.world == nil && e.flight == nil {
			delete(s.entries, nodeID)
		}
	}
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

	// What the stream said on an earlier connection says nothing about
	// the registry now, and a stream that has only connected has said
	// nothing yet: a line has to arrive on this one.
	s.line = false

	if !connected {
		return
	}

	now := s.now()

	s.feedAt = now

	for _, e := range s.entries {
		if e.named {
			e.next = now
		}
	}
}

// WorldRefusal is how far the registry's refusals have run a named node's
// grace.
type WorldRefusal struct {
	// Counted is how much refusal has been counted against the node.
	Counted time.Duration

	// Last is when the registry last refused a read of this node that
	// counted, if no read of it has gone unanswered since, and zero
	// otherwise.
	Last time.Time
}

// WorldMarks is what the head knows about the nodes whose Worlds are not
// current, as it is written to the disk beside the Worlds themselves.
type WorldMarks struct {
	// Changed is every node the stream has named and the head has not
	// read, with the revision the stream named, zero where it named none.
	Changed map[types.NodeID]int64

	// Refused is, for the nodes among Changed that the registry has been
	// refusing, what has been counted against each.
	Refused map[types.NodeID]WorldRefusal

	// Closed is the nodes among Changed whose grace has run out.
	Closed []types.NodeID

	// Refusing is when the registry last refused any read that counted, if
	// nothing else has been heard of it since, and zero otherwise: a
	// refusal with an answer after it has no time running on from it.
	Refusing time.Time

	// At is when the marks were taken.
	At time.Time
}

// snapshot is what the runner persists: every World held, and the marks.
func (s *worldStore) snapshot() (map[types.NodeID]*registry.World, WorldMarks) {
	s.mu.Lock()
	defer s.mu.Unlock()

	worlds := make(map[types.NodeID]*registry.World, len(s.entries))
	marks := WorldMarks{
		Changed: map[types.NodeID]int64{},
		Refused: map[types.NodeID]WorldRefusal{},
		At:      s.now(),
	}

	for nodeID, e := range s.entries {
		// A World the registry has since said is not there is not
		// written down: off the disk it would be served as last seen.
		if e.world != nil && e.none == nil {
			worlds[nodeID] = e.world
		}

		if !e.named {
			continue
		}

		marks.Changed[nodeID] = e.wanted

		if refusal := s.refusal(e); refusal != (WorldRefusal{}) {
			marks.Refused[nodeID] = refusal
		}

		if e.closed {
			marks.Closed = append(marks.Closed, nodeID)
		}
	}

	// The head's own open gap is written only while it has a node to count
	// against.
	if s.grace > 0 && len(marks.Changed) > 0 {
		marks.Refusing = s.refusedAt
	}

	slices.Sort(marks.Closed)

	return worlds, marks
}

// refusal is what is written down of one named node's count: how much has
// been counted against it by either clock, and the refused read of its own
// that time may still be running on from. Called with the lock held.
func (s *worldStore) refusal(e *worldEntry) WorldRefusal {
	if s.grace <= 0 || e.world == nil || e.none != nil {
		return WorldRefusal{}
	}

	return WorldRefusal{Counted: s.refusedFor(e), Last: e.counted}
}

// load seeds the store from disk at boot. Every document is UNVERIFIED: the
// head has not spoken to the registry on this run, so each is read before it
// is served and stands as it is only if that read fails. A node the last run
// knew to be changed and unread is named again, so the grace applies to it.
//
// # What a restart counts
//
// The grace does not start again: a node the last run had counted refusal
// against has that much counted still, and one the last run had closed is
// closed still. What a restart must not do is count more than the run it
// follows would have.
//
// In a running head, time counts toward the grace only across the gap between
// one refused read and the next, and no more than [worldRefusalGap] of it
// ([worldStore.failed]). A head that stops inside such a gap has left it
// open, and the head that starts takes it up: the next read, if it is refused
// too, adds the gap, restart included, up to the same limit. That is the
// whole of what the time the head was down can add, and it is what the head
// would have added had it not stopped. A head that stopped longer after a
// refused read than one gap had no gap open from it; neither had one that had
// heard an answer since, or nothing. And a time written down that is still to
// come, on a clock that was set back, says nothing at all.
//
// A gap is taken up once for each restart, not once for a node's life: a head
// restarted over and over, refused a read before it stops and another as it
// starts, counts a gap each time.
//
// Both clocks are taken up the same way: the head's from the last read of any
// node that was refused, and a node's own from the last refused read of that
// node. One thing is not carried, which is when a node was named: a node named
// inside the head's open gap has the whole gap counted where the running head
// would have counted it from the naming. That is under one gap, once.
//
// The wall time the refusals began is deliberately not what is carried. Time
// since then includes every answer in between, every minute the registry was
// away and every minute a node waited its turn, none of which is refusal.
func (s *worldStore) load(worlds map[types.NodeID]*registry.World, marks WorldMarks) {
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

	for nodeID, revision := range marks.Changed {
		e := s.entries[nodeID]
		if e == nil {
			e = &worldEntry{}
			s.entries[nodeID] = e
		}

		e.named = true
		e.namedAt = s.seq
		e.wanted = revision
		e.since = now
		e.base = s.refusedTotal
	}

	// A head whose grace is set to never close closes nothing, and a node
	// with no World written beside it has nothing to be closed from.
	if s.grace <= 0 {
		return
	}

	shut := func(nodeID types.NodeID, counted time.Duration) {
		e := s.entries[nodeID]
		if e == nil || e.world == nil {
			return
		}

		if !e.named {
			e.named = true
			e.namedAt = s.seq
			e.since = now
		}

		e.refused = max(counted, s.grace)
		e.base = s.refusedTotal - e.refused
		e.closed = true
		e.closedAt = now
		e.next = now

		log.Warn().
			Uint64("node.id", nodeID.Uint64()).
			Int64("world.revision.wanted", e.wanted).
			Dur("refused.for", e.refused).
			Msg("the registry was refusing a changed world past the grace when this head last ran; " +
				"the node is closed until it is read")
	}

	// Whether the last run stopped with a gap open after this refused
	// read: it stopped inside the gap, and neither time is still to come.
	open := func(last time.Time) bool {
		return !last.IsZero() && !last.After(marks.At) && !marks.At.After(now) &&
			marks.At.Sub(last) <= worldRefusalGap
	}

	if open(marks.Refusing) {
		s.refusedAt = marks.Refusing
	}

	for nodeID, refusal := range marks.Refused {
		e := s.entries[nodeID]
		if e == nil || !e.named || e.world == nil {
			continue
		}

		counted := max(refusal.Counted, 0)
		if counted >= s.grace {
			shut(nodeID, counted)

			continue
		}

		// Both counts go on from what was counted: the node's own, and
		// the head's as this node sees it.
		e.refused = counted
		e.base = s.refusedTotal - counted

		if open(refusal.Last) {
			e.counted = refusal.Last
		}
	}

	for _, nodeID := range marks.Closed {
		if e := s.entries[nodeID]; e != nil && !e.closed {
			shut(nodeID, e.refused)
		}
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

// queue is the longest-waiting node of each kind the queue is read from: a
// closed node whose retry is due; a node a device is waiting on; a node the
// stream named; a node never verified; a node the registry said it has no
// World for, though the head holds one; a World of an age to check again.
type queue struct {
	shut, waited, named, owed, none, old candidate
}

// pump starts at most one read from the queue, never sooner than a pace after
// the last, and only when the budget has one and a reader is free. It is every
// read that is not a first one made at once: retries, the sweep, the checks of
// a World grown old, and the first reads the budget had nothing for when they
// were asked. It also closes the nodes whose grace the registry's refusals
// have run out; see [worldStore.failed].
func (s *worldStore) pump() {
	s.mu.Lock()
	closed := s.step()
	wake, stopped := s.wake, s.stopped
	s.mu.Unlock()

	if len(closed) > 0 && wake != nil && !stopped {
		wake(closed)
	}
}

// step is [worldStore.pump] with the lock held. It answers the nodes it
// closed, whose maps have to be built again.
func (s *worldStore) step() []types.NodeID {
	now := s.now()

	q, closed := s.survey(now)

	nodeID, reason := s.pick(q)
	s.waiting = reason != ""

	if !s.paced.IsZero() && now.Sub(s.paced) < s.pace {
		return closed
	}

	// No read is started from the queue while every reader is busy: it
	// would be paid for and then wait behind them, and a registry that has
	// stopped answering would be sent every read that piled up so, together,
	// when it answered again. Nothing is spent and nothing waits; the queue
	// goes on when a reader is free.
	if reason == "" || s.flying >= worldReaders || !s.spend(now, false) {
		return closed
	}

	// Keep the phase of a steady run, so a late tick does not make the
	// pace slower than it says; start afresh after an idle stretch, so an
	// idle stretch does not buy a burst.
	if s.paced.IsZero() || now.Sub(s.paced) >= 2*s.pace {
		s.paced = now
	} else {
		s.paced = s.paced.Add(s.pace)
	}

	s.turn++
	s.fly(nodeID, reason)

	return closed
}

// survey walks every entry once: it sets the gauges, reports a missed event
// that has waited long enough, closes a named node the registry's refusals
// have run the grace out for, and answers the longest-waiting candidate for
// each kind of read the queue makes, with the nodes it closed. Called with the
// lock held.
func (s *worldStore) survey(now time.Time) (queue, []types.NodeID) {
	age := s.ttl
	if s.feedUp {
		age = s.audit
	}

	var (
		q              queue
		shut           []types.NodeID
		unread, closed float64
	)

	for nodeID, e := range s.entries {
		// The registry refusing the head's reads counts against a node
		// that is named and unread whether or not it was the one asked
		// about. This is where a node nobody has got round to asking
		// about is closed.
		if s.grace > 0 && e.named && !e.closed && e.world != nil && e.none == nil {
			if s.refusedFor(e) >= s.grace {
				s.shut(nodeID, e, now, e.err)

				shut = append(shut, nodeID)
			}
		}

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

		due := !e.next.After(now)

		switch {
		case e.closed:
			if due {
				q.shut.offer(e, nodeID, e.next)
			}
		case !e.demanded.IsZero():
			if due {
				q.waited.offer(e, nodeID, e.demanded)
			}
		case e.named:
			// A node not yet asked about has waited since it was
			// named; one that failed, since its retry fell due.
			switch {
			case !due:
			case e.attempts == 0:
				q.named.offer(e, nodeID, e.since)
			default:
				q.named.offer(e, nodeID, e.next)
			}
		case e.owes():
			if due {
				q.owed.offer(e, nodeID, e.next)
			}
		case e.unanswered() && e.world != nil:
			if !now.Before(e.askAt) {
				q.none.offer(e, nodeID, e.askAt)
			}
		default:
			if age > 0 && now.Sub(e.asked) >= age {
				q.old.offer(e, nodeID, e.asked)
			}
		}
	}

	registryWorldsUnread.Set(unread)
	registryWorldsClosed.Set(closed)

	return q, shut
}

// pick answers which node the next read from the queue is of and why, and an
// empty reason when there is none to make. Called with the lock held.
//
// # Who is read next
//
// Two kinds of node have a reason to go first, and neither may have the whole
// queue. A closed node is a device cut off, so it is not left behind a long
// queue. A node a device is waiting on is a device with no map. But which
// nodes those are is not the head's to say — a registry that goes on refusing
// keeps nodes closed, and a device asks as often as it likes — and a queue
// that served only them would never ask about the node the stream named a
// moment ago, which is the one whose access may have been withdrawn.
//
// So the reads are shared by turns. Every other read goes to those two kinds
// first, turn about between them, and the rest go to everything else first:
// a node the stream named, a node never verified, a node the registry said it
// has no World for, a World grown old, each the longest-waiting of its kind. A
// turn nobody of its kind wants goes to the others.
func (s *worldStore) pick(q queue) (types.NodeID, string) {
	first := func() (types.NodeID, string) {
		switch {
		case q.shut.e != nil && (q.waited.e == nil || s.turn%4 < 2):
			return q.shut.id, readRetry
		case q.waited.e != nil:
			return q.waited.id, readDemand
		default:
			return 0, ""
		}
	}

	rest := func() (types.NodeID, string) {
		switch {
		case q.named.e != nil && q.named.e.attempts == 0:
			return q.named.id, readChange
		case q.named.e != nil:
			return q.named.id, readRetry
		case q.owed.e != nil && q.owed.e.attempts > 0:
			return q.owed.id, readRetry
		case q.owed.e != nil:
			return q.owed.id, readSweep
		case q.none.e != nil:
			return q.none.id, readRetry
		case q.old.e != nil && s.feedUp:
			return q.old.id, readAudit
		case q.old.e != nil:
			return q.old.id, readTTL
		default:
			return 0, ""
		}
	}

	if s.turn%2 == 1 {
		first, rest = rest, first
	}

	if nodeID, reason := first(); reason != "" {
		return nodeID, reason
	}

	return rest()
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
