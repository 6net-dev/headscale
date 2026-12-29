# Registry mode

Setting `registry.url` makes an external registry — Gentility — authoritative
for topology and addressing, and this head becomes the thing that serves what
the registry renders. Four channels carry that, all authenticated in both
directions with the one shared secret (`registry.bearer`, `registry.bearer_path`
or `REGISTRY_BEARER`): the head **fetches a World per node** by head node id and
rewrites every outbound netmap from it — addresses, names, DNS and packet
filters — and **follows a change stream** with a cursor, reading a node's World
again when the stream names it, and every World when the stream cannot say what
it missed; the registry
**calls the head's own API** for what a World cannot express, minting a
pre-auth key and deleting a node; and the head **calls back synchronously**,
from inside the write transaction, on a registration (carrying the pre-auth
key id, both keys and the node id it has just allocated) and on a node key
rotation. Those last two are the operating rule that matters when reading this
code: **the head commits nothing the registry has not recorded** — a refusal or
an outage rolls the node write back and the node never existed, and the client
retries, which is safe because the registry's register is idempotent by content
and its rotate is idempotent on the new key.

**An id the head has sent to the registry is not given to another machine.** The
head reserves the id of a new node in a write of its own before the one that
sends it, so the id stays taken when that write is undone and after a restart,
on SQLite and on Postgres. Each attempt to register a new node takes one id,
whether or not the node is kept, so ids have gaps. If the registry refuses an id
because it has another node under it, that attempt fails and the next one is
sent with a new id. On Postgres `nodes.id` must have a sequence, owned by the
column or as its default, or no node can be registered.

Cut off from the registry, the head is **fail-static, not fail-closed**: it goes
on serving the netmaps it last rendered — including access the registry has
since revoked — for as long as the cut lasts, which is why the revocation SLA
is "head reachable" and is measured.

## Three conditions a deployment has to meet

Each of these was once a comment asking an operator to be careful. Each is now
enforced or reported by the head itself, because the failures they cause all
look like something else.

**The base domain must match, and there must be one.** `dns.base_domain` must
equal the registry's `OVERLAY_BASE_DOMAIN`. The rendered World now carries its
own `base_domain` and that is what the head composes search domains and
fallback names from, so a disagreement no longer produces wrong names — but it
does mean everything else the head composes from its own config is wrong, and
the first World that disagrees is reported at **Error**. A `registry.url` with
an empty `dns.base_domain` **refuses to boot**: it is what the head falls back
to for a World that carries none, and empty it would serve no search domains
and no names at all.

**Enrolment is by pre-auth key only.** An enrolment is identified on channel 3
by the pre-auth key id the registry minted through the head's API, and there is
no other name for one. So `headscale nodes register` and the OIDC callback are
**refused** in registry mode rather than creating a node the registry has never
heard of — which would be unreported, never rendered, and refused as an unknown
node by every map build for the whole of its life. A node key rotation
presented on those same interactive paths is refused for the same reason: the
re-registration path, which does hold a pre-auth key, is where channel 4
records a rotation.

**The cache volume must be writable by the head.** `registry.cache_path` holds
the World cache and the change-stream cursor, and it is what makes fail-static
survive a restart. The container runs as uid 65532 with no shell, and a **bind
mount arrives with the host's ownership**, so the host directory needs
`chown 65532:65532` before it is mounted. Nothing fails visibly if it does not:
the head serves and follows the stream exactly as before, and only comes back
from every restart with no cursor and no Worlds, reading every node again
before it can serve any of them. The first failed write says so at **Error**.

## When the head reads a World

The head holds a copy of every node's World and builds every netmap from the
copy. Building a netmap reads nothing from the registry, with two exceptions. A
node the head has had no answer about since it started is read once, while the
budget below has a read for it: a map waits up to three seconds for the node's
own World and up to two seconds for each such peer, one after another. And a
node the registry has rendered nothing for yet, which is refused its netmap, is
read again when its device asks again: five seconds after the last answer, then
ten, twenty and forty, and once a minute from there, however often the device
asks.

A peer whose read is not answered inside that wait is left out of that map,
and so is one the budget had no read for. The map is built again when the
peer's World lands, for every node that can see the peer.

What makes the head read is the change stream:

- **An event names a node at a revision.** If the head already holds that
  revision, or a later one that the stream has not named, nothing is read: an
  event sent again costs no request. An event that names a revision **lower**
  than the last one the stream named for the node is read: revisions only
  rise, so a stream that steps back is a registry that was restored. So is an
  event that names no revision. Otherwise the node is read once: at once while
  the budget holds a read, and in its turn when it does not. When the read
  lands the node is sent a new netmap, and so is every node that can see it,
  if what they see of it (its addresses, its names) has changed.
- **The stream cannot say what was missed.** With no cursor, or a cursor
  behind the registry's horizon, every registered node is read again, eight a
  second, while events go on being served. An event the head cannot read (a
  node id that is not a number, a kind it does not know) is passed over and
  the same sweep is owed for it; it is made when the stream next connects,
  which is at most fifteen minutes away, because the registry ends every
  stream after fifteen minutes.
- **An event names no node.** The registry can render a World for a node that
  has not registered on this head. The event is passed over and nothing is
  owed for it; the registration answers with the node's World.
- **The stream is down.** A stream that says nothing for forty seconds is
  taken to be down (the registry's stream says something every fifteen). Each
  World is then read again once it is a minute old, at the same eight a
  second. A head whose stream has been down for an hour and whose reads are
  answered is therefore a minute behind with up to 480 nodes, and one round of
  all its nodes behind with more. One whose reads are not answered either
  serves what it last held, for as long as that lasts.
- **The stream has ended, or an attempt at it failed.** The head asks for it
  again after a delay that doubles from three seconds to a minute, and is three
  seconds again once the stream has connected. A read of a World that the
  registry answers cuts the delay after an attempt that failed, once in an
  outage and only when the attempt was not refused: the stream is then asked
  for within a second. The delay after a stream that had connected is not cut.
  An outage ends when the stream connects.
  - **The bound.** Whatever the registry does, at most one delay is cut in any
    minute, and every other delay is as long as it would have been.
  - **An answered read** is one answered with the node's World, with a 404 that
    says `removed` or `unknown_node`, or with a 409, since the stream's last
    request could go out. A refusal, an error and a 200 that is not the node's
    World are not; nor is the answer to a registration or a key rotation.
  - **A refused attempt** is one answered, once redirects are followed, with
    any HTTP status but 200, or one the head did not make because its budget
    was spent. A proxy that answers 502 or 503 while the registry is away is
    therefore a refusal, and behind one no delay is cut. (A 410 for a cursor
    is followed at once by a request without the cursor.)
- **Once an hour** (`registry.audit_interval`) each World is read again
  whatever the stream said. A difference no event announces within thirty
  seconds is an event the stream lost: it is applied, logged at **Error** and
  counted in `headscale_registry_missed_events_total`.

### One budget for every call

Every call the head makes of the registry comes out of one budget: **480 calls
held, and eight more a second** (`registry.read_burst`, `registry.read_rate`).
That is every read of a World, and also every registration, every key rotation
and the change stream's own request. So a head makes at most 480 calls at once
and 480 a minute after that, with 40 nodes or with 3,000, whether the registry
answers, refuses or has stopped answering.

A read is paid for when it is started, and is sent when one of the head's
eight readers is free. Against a registry that has stopped answering those are
not the same moment, so two rules keep a pile of paid-for reads from being
sent together when it answers again. No read is started from the queue while
all eight readers are busy: nothing is spent and nothing waits. And a first
read that is paid for and not yet sent keeps its place in the budget, which
fills only as far as 480 less those. A registry that hangs for five minutes
is sent eight reads every three seconds meanwhile, and at the moment it
answers is sent nothing that had been waiting; one that is asked twice as
fast as it answers never has more than 480 reads waiting to be sent and calls
left in the budget, taken together. First reads started while the queue has
nothing due are not held back, so a node that falls due after them waits
behind them for a reader: about six seconds when 160 nodes a second are newly
named and the registry takes a second to answer, and about twenty-six at 800
a second.

**The two settings must stay below what the registry allows one head.** A head
that asks for more than it is allowed is refused, and a refusal is not free:
see below.

The first read for an event or for a map build is made at once while the
budget holds one. Everything else is read from a queue, one read every 125 ms:
a first read the budget had nothing for, retries, the sweep, the audit. A read
that fails is asked again after 250 ms, doubling to five seconds.

The queue shares its reads by turns. Half go first to nodes that are closed
and to nodes a device is waiting on, turn about between the two; half go first
to the node the stream named longest ago, then to the sweep, to nodes the
registry said it had no World for, and to the audit. A turn nobody of its kind
wants goes to the others. A node that is named again while it waits keeps its
place.

**A registration, a key rotation and the stream's request go ahead of the
reads,** and are made at once while the budget holds a call, whatever is
waiting to be read. With the budget empty they are made eight a second; with
the budget empty and nodes waiting to be read, a call and a read take turn
about, four a second each, so that devices enrolling one after another do not
hold back the read of a node that changed. Five hundred devices enrolling at
once on a head with a full budget are recorded with the registry 480 at once,
during a sweep or not, and the last two and a half seconds later, or five
seconds later if nodes are waiting to be read all that time. The device waits
for its registration that long, and five seconds is as long as a call waits,
so in that second case the last of them may fail and be asked again. A call
that has waited five seconds for the budget is not made: the registration
fails with a server error, nothing is written, and the device's client asks
again, which is safe because a registration is recorded once however often it
is sent. The call itself then has five seconds to be answered, so a
registration holds its database transaction open for ten seconds at the most.

**When many nodes change at once they are read in the order they were named.**
A thousand nodes named in one instant are all read 65 seconds later and three
thousand 5 minutes 15 seconds later, with nothing refused and no node closed
(run against a model of a registry that allows 600 calls and ten more a
second, with five other changes a second arriving throughout). A change named
while that queue is being read waits its turn behind it: at most one second
for every eight nodes ahead, so 125 seconds behind a thousand and 375 behind
three thousand, whoever those nodes belong to. **A change among N nodes
named at once therefore waits up to (N − 480) / 8 seconds to be read.** The
node is served its last World for that time; it is not closed, because nothing
has been refused. A head restarted with three thousand nodes named in its
cache file reads them at the pace alone, in 6 minutes 15 seconds.

### A head that has just started

A head that starts has to read every World again, and has 480 calls and eight
a second to do it with. What it serves meanwhile depends on the cache file.

- **With the file,** every node is served the World written there from its
  first netmap, complete, while the Worlds are read again: 480 at once and the
  rest eight a second, so a thousand nodes are all read 65 seconds after the
  start. A read that finds what the file said sends nobody a new netmap. A
  thousand nodes that connect at once are built a thousand netmaps and no
  more.
- **Without the file,** a node is refused its netmap until its World has been
  read, and its device keeps the netmap it had. The first 480 nodes are served
  at once, and the rest as their Worlds land, the last 65 seconds after the
  start at a thousand nodes. A netmap built meanwhile leaves out the peers not
  yet read, and is built again as each lands. A thousand nodes in two hundred
  networks of five were built 2,416 netmaps in all: the first thousand, one
  more for each node whose World landed, and one for each end of a path whose
  other end was missing.

### A read the registry refuses

What the head does with a read that gives no World depends on what was said.

| The registry's answer | What the node is served | What nodes that see it are served |
| --- | --- | --- |
| 404 `removed` | no netmap; the head deletes the node | it is dropped |
| 404 `unknown_node`, 409 `not_rendered` | at once, a netmap with its own addresses and nothing else; no netmap if it never had a World | it is dropped |
| a World of a renderer version this head cannot read | no netmap | it is dropped |
| 429 | its last World, for `registry.refused_world_grace`; then its own addresses and nothing else, until the read lands | it stays, as last seen |
| any 5xx, 401, 410, a 404 that is not the registry's; or a 200 with a body that is not this node's World (not JSON, JSON that is not a World, larger than 8 MiB, the World of another node) | the same as a 429, counted as described below | it stays, as last seen |
| nothing: connection refused, a timeout, a body cut off | its last World, for as long as that lasts | it stays, as last seen |

A node told there is no World for it (`unknown_node`, `not_rendered`, a
renderer version this head cannot read) is served accordingly at once, and
asked about again: five seconds later, then at twice the wait each time up to
a minute, until the registry gives a World for it or says it is removed. A
node that was served a World before is asked about by the head itself; one
that never had a World, when its device asks for its netmap.

A 200 the head cannot use is logged at **Error** with the node and the size of
the body, once a minute for each node at most.

The grace (thirty seconds by default) exists so that a registry which is **up
and will not answer** about a node whose World has changed cannot leave that
node holding access that may have been withdrawn. It runs only for a node the
stream has named and the head has not read.

**What is counted is the time between one refused read and the next, and no
more than five seconds of it.** Time the head spends not asking is not the
registry refusing: one read refused, forty seconds in which the head asks
nothing, and a second read refused count as five seconds, not forty. Two
counts are kept, and a node is closed by whichever reaches the grace first:

- **The registry refuses the reads of that node.** The time between one
  refusal of the node and the next is counted.
- **The registry refuses the head's reads, whichever nodes they were of.** The
  time between one refused read and the next is counted against every node
  that is named and unread, from when it was named, the ones the head has not
  yet asked about included. A read that is answered in between is not counted,
  nor is the gap either side of it, and it takes nothing off. A registry that
  refuses nine reads in ten therefore closes those nodes after 37.5 seconds
  where one that refuses everything closes them at 30, and one that answers
  nearly everything does not close them.

**A 429 always counts.** Any other answer in the fifth row of the table may
not be the registry's own, so it counts only when the change stream has
delivered a line since the last such answer that was counted.
That is what tells a registry that is failing from one that is stopped behind
a proxy that still answers: the stopped one's stream is silent, and nothing
closes. A registry whose stream is alive while its reads fail closes a named
node thirty seconds after it was named if events are arriving, and between 80
and 110 seconds after if the stream carries only its fifteen-second heartbeat:
one fault is counted for each heartbeat, and how the heartbeats fall against
the naming and the retries decides the rest.
Time the registry is away does not count, and does not undo what has been
counted. Time the head spends working through its own queue, with nothing
refused, does not count either.

A node closed this way keeps its control session and its own addresses, sees
no peers and is given no packet filter rules. It is asked about again a second
after it closes and then at twice the wait each time it is refused, up to
thirty seconds. When a read of any node is answered after refusals, a closed
node whose own last read was refused with a 429, or not answered at all, is
due at once and its wait starts again from a second: what kept it closed was
the registry not giving, and it gives again. A closed node whose own last read
was answered with an error may be failing for itself alone, so it is asked
about early once and keeps its own wait. Closed nodes have half the queue's reads at the most while other
nodes are waiting, so nodes that stay refused do not keep the rest from being
read. Each closing and each reopening is one **Warn** / **Info** line naming
the node, the revision it is waiting for and how long;
`headscale_registry_worlds_closed` is how many are closed now, and
`headscale_registry_worlds_unread` how many the stream has named that are not
yet read.

**A restart does not start the grace again, and does not run it either.** The
cache file is written within a second of a read landing, a refusal being
counted or a node closing, and always on a clean shutdown. While refusals are
being counted it is therefore rewritten once a second. Beside each World
it holds which nodes the stream has named and the head has not read
(`changed`); for each of those the registry was refusing, how much has been
counted against it and when its own last refused read was (`refused`, with
`counted_ms` and `last`); the last refused read of any node, if nothing else
has been heard since (`refused_last`); when all of that was written
(`refused_as_of`); and which nodes are closed (`closed`). A head that starts
on that file loads a closed node closed, and gives every other node what was
left of its thirty seconds. That is by the larger of the two counts kept for
a node, its own refused reads and the head's since it was named: the file
holds the larger, and both go on from it.

The time the head was down is not counted, however long it was, and neither
is anything else that passed since the refusals began: answers in between,
the registry being away, a node waiting its turn. One refusal followed by two
minutes of a registry that is away and a restart leaves the node open with
its whole grace. There is one exception, and it counts no more than the head
would have counted had it not stopped: a head that stopped within five
seconds of a refused read, having heard nothing else since, takes up the gap
that read left open, so that if its first read after starting is refused too,
the time between the two is counted, up to five seconds. That is one gap for
each restart, not one for a node's life: a head restarted again and again,
each time within five seconds of a refused read and refused again as it
starts, counts a gap each time, and so closes the node sooner than thirty
seconds of its own running. A time in the file that is still to come, on a
clock that was set back, is ignored, and a clock set back after the head has
started takes nothing off what was counted.

A head that keeps being restarted while the registry answers errors and its
stream carries only the heartbeat may never close the node. An error counts
once for each line of the stream, the heartbeat comes fifteen seconds after
a stream connects, and one counted error is no time: a run of the head has to
hear a heartbeat and then be refused a read, which is about eighteen seconds
in, and time is counted only from one such read to the next. So a head
restarted more often than about every eighteen seconds counts nothing, and
neither does one restarted about every twenty-three to thirty-two; restarted
every eighteen to twenty-two seconds, or less often than every thirty-two, it
closes the node in roughly two to four minutes. Under refusals (429) none of this
applies: every refused read counts, and a head restarted in a loop still
closes the node at thirty seconds. A head from before these keys ignores
them, and serves each node its last World until the registry is read.

So for an operator:

- **A planned restart of the registry closes nothing**, at two minutes or at
  twenty, whether the head is refused the connection meanwhile or a proxy
  answers for the registry. Nodes keep their last World while it is away. A
  change the stream named and the head could not read before the registry went
  is read within seconds of its return, ahead of everything else. A change
  made while the stream is down is picked up within a minute of the registry
  answering again: the stream is asked for again at intervals that grow to a
  minute, each World is read again once it is a minute old while the stream is
  down, and whichever of the two comes first carries the change. (With more
  than 480 nodes the once-a-minute reads take a round of all of them.)
- **A registry that is up and refuses one node's read** while it answers
  others closes that node, and no other, thirty seconds after it began
  refusing, and opens it again when the read is answered.
- **A registry that refuses the head's reads for thirty seconds closes every
  node the stream has named and the head has not read**, a gateway's node
  included if it is one of them. Nodes nothing has named keep their Worlds.
  The closed nodes open again by themselves when the registry stops refusing,
  eight a second: two hundred closed nodes are all open 25 seconds after its
  first answer, and that answer is at most thirty seconds in coming. This is
  what closing costs.
- **A registry that refuses the change stream** leaves the head told of no
  change. Nothing is named, so nothing closes: every node is served the World
  the head last read, the head goes on reading each World again once it is a
  minute old, and a change reaches a device when the stream is given again
  or when that node's read is answered, whichever comes first. If the reads
  are refused as well, changes wait until one of the two is answered. It
  takes no restart to get here: the registry ends every stream after fifteen
  minutes, and the reconnect comes out of the same budget as the reads. The
  head says so at **Error** once the stream has been refused for thirty
  seconds and again every minute it lasts, and
  `headscale_registry_feed_down_seconds` is how long ago the stream last
  answered (zero while it is connected). Alert on both.
- **After the registry is restored from a backup, stop the head, remove the
  file at `registry.cache_path` and start it.** The file holds how far the
  head has followed the stream, and that is now ahead of the restored
  registry: a head that keeps it is told of no change until the registry's own
  count has passed it, and finds each change only at the hourly audit.
  Restarting the head with the file in place reads every World again and
  keeps the same place in the stream, so it is not enough.

`headscale_registry_world_reads_total{reason,result}` counts every read by why
it was made (`change`, `demand`, `retry`, `sweep`, `audit`, `ttl`) and how it
ended (`world`, `none`, `refused`, `faulted`, `unusable`, `unreached`).

## Two things that are not what they look like

**Renaming a node does nothing a peer can see.** `headscale nodes rename`
changes `GivenName`, which is what upstream headscale builds a node's netmap
name from. In registry mode the rewrite replaces that name with the World's —
the registry composes `<label>.<org>.<base_domain>.` and the head is a consumer
of it — so a rename is visible in the head's own database and CLI and nowhere
else. A node is renamed by renaming its grant in the registry.

**`change.VisibilityChange` is not the way to say a peer became invisible.**
The batcher reads `Change.PeersRemoved` as a list of nodes being deleted: it
drops each one and closes its control session. That is right for a deletion and
disastrous for a node that has merely lost sight of a peer, which would be
disconnected for someone else's policy change. Lost visibility is expressed by
computing the removed set per recipient at build time — which is what the
registry rewrite does — and putting it in `tailcfg.MapResponse.PeersRemoved`, a
different struct that nothing treats as a deletion.

## A registration the device did not hear answered

The head writes a registration and then answers it, and the answer may not
arrive. The head then holds a node and a spent key, and the device holds
nothing it can use: the client makes a new node key for every login it tries, so
its next attempt is the same machine with the same key under a node key the head
has not seen. Upstream headscale refuses that as a key already used, and the
device cannot register until the node is removed.

This head lets it through. The node is given the new node key, which is recorded
with the registry as a rotation, and keeps its id, its addresses, its owner and
its tags. Its name, its host information and, for a node with an owner, its
expiry are taken from the request, as they are when a node registers again under
the node key it has. All of these must hold:

- the key is the one that made this node, and has not expired or been deleted;
- the node has not expired;
- nothing has been heard from the node: no map request of its has been stored,
  and no map session has been opened for it since the head started;
- the node has been let through fewer than three times since the head started;
- whoever sent the request is still there to be answered.

Anything else is refused as it is on upstream, and a node that has connected
rotates its node key with a valid key. A rotation the registry does not record
leaves the node under the node key it had. One the registry refused is one of
the three. One it did not judge is not: it could not be reached, or answered 5xx
or 429, or the head had no call left to make.

### A call the registry did not answer

The registry can lose an answer too. The head calls it from inside its own
write and undoes the write when the call gets no answer, but the registry may
have recorded the call. It then holds a node key the head does not, and refuses
what the device sends next, which is under another node key again.

So the head remembers the call, and sends that same one again before the new
one. If the registry had recorded it, it accepts it again. If it had not, it
judges it then, as it would have the first time, and may refuse it.

The same is done when the registry recorded a call and said so, and the head's
own commit then failed.

- **A registration** is remembered by its pre-auth key and machine. The next one
  from that machine with that key is made in one write: the first node key is
  registered again, under the id the new node has, and then rotated to the node
  key the device has now. The id is a new one for each attempt, as for any
  registration.
- **A rotation** is remembered by its node, whichever pre-auth key it came with.
  It is sent again, and the node is then rotated from the node key it named.

A call has had no answer when the registry could not be reached, when the time
for it ran out, when the answer could not be read, and when it was a 5xx or
another status the head has no meaning for. A refusal (401, 404, 409 or 422, and
for a registration 403 or 410) or a 429 says the call was not recorded, and a
call the head had no budget for was not sent, so none of those is remembered.

What is remembered decides nothing about who may register. It is looked at only
once a request has been let through, and never for another machine or another
node, nor a registration for another pre-auth key.

The registry may not accept the call it is sent again:

- **It refuses a registration.** No other call is made, nothing is written, and
  the device is told as it is of any refusal. The registration stays remembered,
  because the refusal may be of the id, and the next attempt has another. If it
  is of anything else, each attempt with that pre-auth key is refused in the
  same way for as long as the registration is remembered. That is so for a first
  call the registry never judged and would have refused. **A new pre-auth key
  clears it.**
- **It answers a registration 5xx.** The attempt fails and the registration stays
  remembered, however often that happens. The registry may have recorded it, and
  the key is then bound to the node key it names, so no other is registered with
  that key. One that is answered 5xx for good is cleared by a new pre-auth key
  too.
- **It refuses a rotation.** The registry does not have it, so the new one is
  sent in the same write, from the node key before it, and is judged by itself.
- **It answers a rotation 5xx.** The attempt fails and the rotation stays
  remembered. From the third 5xx in a row to the same one sent again, the new
  one is sent in the same write without it, so a call that keeps failing does
  not stand in the way of the ones after it. If the new one is not judged
  either, the first is still the one remembered.

At most 4096 calls are remembered at a time, with one for a pre-auth key's
registration and one for a node. One is dropped when the head has kept what the
device asked for, when its node is deleted, and an hour after it was last sent.
A registration is dropped when its pre-auth key expires, if that is sooner. When
4096 are held a new one is not remembered, a warning is logged, and none is
dropped to make room.

The calls of one write share ten seconds, which is what one call may take, so a
write is held open no longer than before.

**They are in memory: a head that restarts forgets them, and a device whose
registration or rotation was unanswered at that moment may be refused until its
node, if the head has one, is removed and it is given a new key.**

### What remains

Two gaps remain:

- **A sender that has gone and has not been seen to go.** The head knows that a
  sender has gone when its request is reset or its connection closes. A
  connection that is lost and never closed looks open until the head gives up on
  it, and a request that arrived on one is still let through. If it is handled
  after the request that was answered, the node is moved to a node key the
  device no longer uses.
- **A device first heard from while the rotation is being recorded.** Whether
  the node has been heard from is asked when the request is handled, and again
  just before the registry is called. It is not asked after, because the
  registry then holds the new node key. The call takes ten seconds at the most.
  The node of a device first heard from during it is moved to the new node key,
  and its database row may hold the old one until the row is next written.

## The computer listener

A proxy can give computers a listener of their own to reach the head on. It
marks each request there with `X-Gentility-Computer-Listener`, replacing
whatever the client sent. The head reads the mark on the `/ts2021` upgrade, by
presence and not by value, and a marked session **may carry only a computer's
own node**, which the registry is the one to say:

- A machine with no node may only register with a pre-auth key, and the
  registration goes to the registry with `computer_listener: true`. A key that
  is not a computer's is refused there (409 `not_a_computer`), so the write
  rolls back, and the client hears a failed registration.
- A machine with a node needs the World of every node with its machine key to
  say `computer: true`. If one does not, or has no World to read, the request
  gets a 403 before its handler runs, and nothing it carries is stored.
  A client retries a 403, so a node whose World comes to say so is let in.

The mark only ever refuses. A client that sends it on any other listener asks
for these refusals and gains nothing.

## Settings

| Key | Default | What it is |
| --- | --- | --- |
| `registry.url` | unset | The registry. Unset is upstream headscale. |
| `registry.bearer` / `registry.bearer_path` / `REGISTRY_BEARER` | unset | The shared secret, in both directions. Mutually exclusive; the environment wins. A `url` with no bearer refuses to boot. |
| `registry.cache_path` | `/var/lib/headscale/registry-cache.json` | The World cache and the change cursor. Must survive a restart, and must be writable. |
| `registry.refused_world_grace` | `30s` | How long a node whose changed World the registry refuses to give keeps its last one, before it is served nothing until the read lands. Counted only while the registry is there. `0` never closes a node. |
| `registry.audit_interval` | `1h` | How often every World is read again whatever the change stream said. `0` turns the audit off. |
| `registry.read_burst` | `480` | How many calls the head may make of the registry at once: reads of Worlds, registrations, key rotations and the change stream's request together. |
| `registry.read_rate` | `8` | How many more it may make each second, from 1 to 1000. With `read_burst`, this must stay below what the registry allows one head. |

The two durations are written with their unit (`30s`, `1h`) and are `0` or a
second or more. A value with no unit, a negative one or one under a second
**refuses to boot**, and so does a `read_burst` or `read_rate` of zero or less:
a bare `30` would otherwise be read as thirty nanoseconds.

`registry.refresh_timeout` is no longer read: the sweep it capped does not hold
the change stream up any more. A config that still sets it boots as before and
says so in one **Warn** line at start.
