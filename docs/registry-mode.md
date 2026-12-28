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
node the head has had no answer about since it started is read once, and its
map waits up to three seconds for that answer. And a node the registry has
rendered nothing for yet, which is refused its netmap, is read again when its
device asks again, five seconds apart at the closest.

What makes the head read is the change stream:

- **An event names a node at a revision.** If the head already holds that
  revision or a later one, nothing is read: a replayed, duplicated or reordered
  event costs no request. Otherwise the node is read once, at once. When the
  read lands the node is sent a new netmap, and so is every node that can see
  it, if what they see of it (its addresses, its names) has changed.
- **The stream cannot say what was missed** (no cursor, a cursor behind the
  registry's horizon, an event that cannot be read). Every registered node is
  read again, eight a second, while events go on being served.
- **The stream is down.** Each World is read again once it is a minute old, at
  the same eight a second. A head whose stream has been down for an hour and
  whose reads are answered is therefore a minute behind with up to 480 nodes,
  and one round of all its nodes behind with more. One whose reads are not
  answered either serves what it last held, for as long as that lasts.
- **Once an hour** (`registry.audit_interval`) each World is read again
  whatever the stream said. A difference no event announces within thirty
  seconds is an event the stream lost: it is applied, logged at **Error** and
  counted in `headscale_registry_missed_events_total`.

Everything but the first read for an event shares one pace of **eight reads a
second**: retries, the sweep, the audit. A read that fails is asked again after
250 ms, doubling to five seconds. Against a registry that refuses everything,
a head with 40 nodes or with 1,000 asks 480 times a minute and no more.

### A read the registry refuses

What the head does with a read that gives no World depends on what was said.

| The registry's answer | What the node is served | What nodes that see it are served |
| --- | --- | --- |
| 404 `removed` | no netmap; the head deletes the node | it is dropped |
| 404 `unknown_node`, 409 `not_rendered` | at once, a netmap with its own addresses and nothing else; no netmap if it never had a World | it is dropped |
| a World of a renderer version this head cannot read | no netmap | it is dropped |
| 429, any 5xx, 401, 410, a 404 that is not the registry's | its last World, for `registry.refused_world_grace`; then its own addresses and nothing else, until the read lands | it stays, as last seen |
| nothing: connection refused, a timeout, a body cut off | its last World, for as long as that lasts | it stays, as last seen |

The grace (thirty seconds by default) exists so that a registry which is **up
and will not answer** about a node whose World has changed cannot leave that
node holding access that may have been withdrawn. It runs only for a node the
stream has named and the head has not been able to read, and only while the
registry is there. A 429 always counts. Any other status counts once the
stream is connected and some World has been read since it connected, which is
what tells a registry that is refusing from one that is starting or stopped
behind a proxy that still answers. Time the registry is away does not count,
and does not undo what has been counted.

A node closed this way keeps its control session and its own addresses, sees
no peers and is given no packet filter rules, and is asked about once a second.
Each closing and each reopening is one **Warn** / **Info** line naming the
node, the revision it is waiting for and how long;
`headscale_registry_worlds_closed` is how many are closed now, and
`headscale_registry_worlds_unread` how many the stream has named that are not
yet read. Whether a node is closed is not written to the cache file: a head
restarted while a node is closed serves that node its last World again until
the grace has run once more.

So for an operator:

- **A planned restart of the registry closes nothing**, at two minutes or at
  twenty. Nodes keep their last World while it is away. A change the stream
  named and the head could not read before the registry went is read within
  seconds of its return, ahead of everything else. A change made after its
  return and before the stream has reconnected (the stream retries at
  intervals that grow to a minute) is read when the stream is back or at that
  node's once-a-minute check, whichever comes first.
- **A registry that is up and refusing** a node's read closes that node, and no
  other, thirty seconds after it began refusing, and opens it again within
  about a second of the read being answered. Measured on the gateway's own
  node with its read refused for 31 seconds: closed for one second.
- **Keep the head's routes on the registry (`/overlay/head/*`) off any shared
  or public edge:** have the head reach the registry directly, on a private
  network. The registry answers those routes a limited number of times a
  minute, and that budget should be the head's alone. A head that is refused
  its reads is the case above.

`headscale_registry_world_reads_total{reason,result}` counts every read by why
it was made (`change`, `demand`, `retry`, `sweep`, `audit`, `ttl`, `probe`) and
how it ended (`world`, `none`, `refused`, `faulted`, `unreached`).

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

`registry.refresh_timeout` is no longer read: the sweep it capped does not hold
the change stream up any more. A config that still sets it boots as before.
