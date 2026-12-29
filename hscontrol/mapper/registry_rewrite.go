package mapper

import (
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/netip"
	"slices"
	"time"

	"github.com/juanfont/headscale/hscontrol/registry"
	"github.com/juanfont/headscale/hscontrol/types"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/rs/zerolog/log"
	"tailscale.com/tailcfg"
)

const (
	// registrySelfTimeout is how long a map build waits for the read of the
	// node's OWN World, where it waits at all. See [worldEntry.demands].
	registrySelfTimeout = 3 * time.Second

	// registryPeerTimeout is what each peer gets, a wait of its own. One
	// deadline shared across a build would hand the last peer in a large
	// netmap whatever the peers before it left over, so a single slow
	// answer would silently drop the tail of the list — and which peers
	// those were would depend on the order they happened to be in.
	registryPeerTimeout = 2 * time.Second
)

// registryRewriteWithheld counts the map responses the rewrite refused to let
// out because it had no World it could use. See the fail-closed note on
// [mapper.rewriteFromRegistry]: the node keeps its last netmap and is told
// nothing, so this counter is the whole of the signal. A removed node's
// response is withheld too and is not counted: the registry answered.
var registryRewriteWithheld = promauto.NewCounter(prometheus.CounterOpts{
	Namespace: "headscale",
	Name:      "registry_rewrite_withheld_total",
	Help:      "total count of map responses withheld because no sealed world could be applied",
})

// peerFate is what one round of the rewrite can say about one peer.
type peerFate int

const (
	// peerKnown: the World was read, or a cached one stands in for it.
	peerKnown peerFate = iota

	// peerRefused: Gentility answered, and the answer was that there is no
	// World here — unknown, revoked, nothing rendered, or a shape this head
	// cannot enforce. The peer is dropped and the drop is announced.
	peerRefused

	// peerUnreached: no answer arrived, and nothing is cached. The round
	// says NOTHING about the peer: it is left out of this response and out
	// of PeersRemoved, because announcing a removal would tell the client a
	// revocation happened on the evidence of a timeout.
	peerUnreached
)

// rewriteFromRegistry makes Gentility authoritative for topology,
// addressing, naming, DNS, and filters: the World contract is applied to
// every outbound MapResponse. The wire head stays authoritative for
// transport (endpoints, disco keys, online).
//
// Fail-closed: a map is built from the World the head holds for the node, and
// with none held the response is withheld entirely — a stale-but-sealed netmap
// beats a fresh one that violates the org seam. The registry is not asked here:
// [worldStore] reads a node when the change stream names it, and a registry
// that cannot be reached leaves the node served as last seen. What is held, and
// what each state of it serves, is [mapper.fetchWorld]'s to say.
//
// The exception is a node the registry says is removed
// ([registry.ErrRemoved]): that is an answer and not an error, so its response
// is withheld whatever was held. It is not counted in
// [registryRewriteWithheld], whose rise means a registry this head cannot use.
// A live stream keeps its last netmap, and a new one fails after the node has
// connected, so the node can show online for about ten seconds a retry. Both
// end when the node is deleted, which the removed event, a sweep, or the read
// that was answered "removed" does.
//
// # What "withheld" means to the node
//
// An error here fails the whole map response. On the ASYNC path — every
// change after the first map — [generateMapResponse] returns that error,
// [Batcher] logs it, and the change is DROPPED. Nothing is retried and nothing
// is sent, so the node simply keeps the netmap it already has until some later
// change is rewritten successfully. That is the fail-closed choice made
// visible: a node holding a slightly old sealed netmap is a node that is still
// only talking to peers a reach grant allowed, whereas sending the head's own
// unrewritten response would publish every device on the head to every other.
//
// It is not free, and it is silent by construction: no client sees an error
// and no reconnect is triggered, so a registry that stays unreachable leaves
// every node frozen at whatever it last held. [registryRewriteWithheld] is how
// an operator sees it happening — a rising counter is the only symptom, and
// the alert belongs on it rather than on the logs.
//
// The SYNCHRONOUS path is different: the initial map for a node that has just
// connected has no last netmap to keep, so the error reaches the caller and
// the session fails, which is the honest answer to "I cannot seal your first
// map".
//
// # A World is keyed by the head's own node id
//
// Not by the node key, which the v0 rewrite used: a key rotates, and a
// document keyed by one would move when nothing about the node did. The id
// the head allocates is the node's identity on this channel from the moment
// it exists, which is also why the registration callback belongs after the
// insert that allocates it — see [registry.NodeID].
//
// # Peers are derived from the filters
//
// The World carries no peer list (master §2.4). The visible peer set is
// every address named as a filter's source or destination, less this node's
// own; a peer is kept only when its OWN World holds one of those addresses,
// and its addresses and names are read from that World. So a peer nothing
// can reach is a peer this node is never told about, and there is no second
// place where a peer's identity is written down.
func (m *mapper) rewriteFromRegistry(nodeID types.NodeID, resp *tailcfg.MapResponse) error {
	if m.worlds == nil || resp == nil {
		return nil
	}

	world, err := m.fetchWorld(nodeID)
	if err != nil {
		if !errors.Is(err, registry.ErrRemoved) {
			registryRewriteWithheld.Inc()
		}

		return err
	}

	visible := visibleAddresses(world)

	if resp.Node != nil {
		applyWorldAddresses(resp.Node, world.Addresses)
		applyWorldName(resp.Node, world.Names, 0, m.worldBaseDomain(world))
	}

	// Peers dropped by the rewrite must be announced in PeersRemoved:
	// an empty Peers list is omitted on the wire and means "no
	// change", so silence would leave stale peers on the client.
	var removed []tailcfg.NodeID

	resp.Peers, removed = m.rewriteWorldPeers(resp.Peers, visible, removed)
	resp.PeersChanged, removed = m.rewriteWorldPeers(resp.PeersChanged, visible, removed)
	resp.PeersRemoved = append(resp.PeersRemoved, removed...)
	resp.PeersChangedPatch = m.keepVisiblePatches(resp.PeersChangedPatch, visible)

	applyWorldDNS(resp, world, m.worldBaseDomain(world))
	applyWorldFilters(resp, world)
	applyWorldDERPMap(resp, world)

	return nil
}

func (m *mapper) baseDomain() string {
	if m.cfg == nil {
		return ""
	}

	return m.cfg.BaseDomain
}

// worldBaseDomain is the name space one World's names live in.
//
// The World's own answer wins. Gentility composes every name under its
// OVERLAY_BASE_DOMAIN and says so in the document, so the head reading its
// own dns.base_domain instead would be one identity owned by two systems,
// agreeing only for as long as two configurations happen to match. The
// config is the fallback for a Gentility that does not send one yet.
//
// It is per-World rather than per-head because a peer is named under the
// document that names IT: the head is a consumer of both answers and has no
// business preferring the viewer's.
func (m *mapper) worldBaseDomain(world *registry.World) string {
	configured := m.baseDomain()

	if world == nil || world.BaseDomain == "" {
		return configured
	}

	m.reportBaseDomain(world.BaseDomain, configured)

	return world.BaseDomain
}

// reportBaseDomain says once, at Error, that the head and Gentility disagree
// about the name space. config-example requires them equal: the head's
// `dns.base_domain` must be the registry's OVERLAY_BASE_DOMAIN.
//
// It is not fatal, and deliberately so. The World's answer is used, so the
// netmap is still sealed and still names its nodes correctly; what a
// disagreement really breaks is everything ELSE the head composes from its
// own config. So this is an operator's alarm, not a refusal — and it fires
// once rather than once per map build, because a per-build Error on a busy
// head is a log nobody reads.
func (m *mapper) reportBaseDomain(rendered, configured string) {
	if rendered == configured {
		return
	}

	m.baseDomainOnce.Do(func() {
		log.Error().
			Str("world.base_domain", rendered).
			Str("config.base_domain", configured).
			Msg("the registry renders names under a different base domain than dns.base_domain; " +
				"they must be equal — serving the registry's")
	})
}

// fetchWorld is a node's own World, the document this map is being rewritten
// from, as the head holds it. Nothing is asked of the registry here except for
// a node the head has never verified a World for ([worldEntry.demands]), and
// for one with nothing to be served ([worldStore.own]).
//
// What is held decides the map:
//
//   - A World, current or last seen: served. A node the registry cannot be
//     reached about is served as last seen for as long as that lasts.
//   - A World the registry has refused past the grace, or says is no longer
//     there (unknown, nothing rendered): the node is CLOSED. It is sent its own
//     addresses and names with no peers and no filters, so nothing passes.
//   - Removed, a shape this head cannot enforce, or nothing held at all: the
//     response is withheld and the node keeps the netmap it has. Only removal
//     and an unknown shape withhold a map that could have been closed instead:
//     a removed node is about to be deleted, and a document this head cannot
//     read is one it cannot say is empty.
func (m *mapper) fetchWorld(nodeID types.NodeID) (*registry.World, error) {
	held := m.worlds.own(nodeID, registrySelfTimeout)

	switch {
	case errors.Is(held.none, registry.ErrRemoved), errors.Is(held.none, errUnsupportedWorld):
		return nil, fmt.Errorf("withholding the map of node %d: %w", nodeID, held.none)
	case held.world == nil && held.none != nil:
		return nil, fmt.Errorf("registry has no world for node %d: %w", nodeID, held.none)
	case held.world == nil:
		err := held.err
		if err == nil {
			err = errWorldUnread
		}

		return nil, fmt.Errorf("registry unreachable and no cached world for node %d: %w", nodeID, err)
	case held.none != nil, held.closed:
		// Not an error: "nothing here" is the registry's answer, and a
		// node told so is served its own addresses and nothing else.
		return closedWorld(held.world), nil //nolint:nilerr
	default:
		return held.world, nil
	}
}

// peerWorld is a peer's World as the head holds it. Like [mapper.fetchWorld]
// it asks the registry nothing, except for a peer never verified.
//
// # A refusal and an outage are different facts
//
// Gentility saying there is no World here ([answered]) is an ANSWER, and the
// peer is dropped and the drop announced. A read that did not complete — a
// timeout, a 5xx, a 429 — is not an answer at all: with a document held the
// peer is served as last seen, and with none this round says nothing about it.
// Treating the second as the first would have every registry hiccup tell every
// client that its peers had been revoked, and a netmap rebuilt from a lie is
// worse than one rebuilt late.
//
// A peer whose World the change stream has named and the head has not yet read
// is served as last seen too. It is not left out: leaving a peer out of a full
// map is a removal as far as the client is concerned, and a peer cut off for a
// read that was refused is a device cut off for nothing.
func (m *mapper) peerWorld(nodeID types.NodeID) (*registry.World, peerFate) {
	held := m.worlds.view(nodeID, registryPeerTimeout)

	switch {
	case held.none != nil:
		return nil, peerRefused
	case held.world == nil:
		return nil, peerUnreached
	default:
		return held.world, peerKnown
	}
}

// supportedWorld refuses a renderer version this head was not built against.
// A document whose shape we do not know is one we cannot enforce, and
// enforcing it wrongly is worse than serving nothing.
func supportedWorld(world *registry.World) error {
	switch world.RendererVersion {
	case registry.RendererVersion1, registry.RendererVersion2:
		return nil
	default:
		return fmt.Errorf("%w: %d", errUnsupportedWorld, world.RendererVersion)
	}
}

// errWorldUnread is a node with no World held whose first read has not been
// answered inside the time a map build waits for it.
var errWorldUnread = errors.New("registry: world read not yet answered")

// errUnsupportedWorld is an ANSWER rather than an outage: reading the document
// again would return the same shape.
var errUnsupportedWorld = errors.New("registry: unsupported renderer version")

// visibleAddresses is the peer set, derived: every address a filter names as
// a source or a destination, less the node's own. A filter is the only thing
// that can put an address here, so a node sees exactly what it has a rendered
// path to or from.
func visibleAddresses(world *registry.World) map[netip.Addr]bool {
	visible := make(map[netip.Addr]bool, 2*len(world.Filters))

	for _, filter := range world.Filters {
		for _, prefix := range []string{filter.Src, filter.Dst} {
			addr, err := netip.ParsePrefix(prefix)
			if err != nil {
				log.Warn().Str("prefix", prefix).Msg("world filter carried an unparsable prefix")

				continue
			}

			visible[addr.Addr()] = true
		}
	}

	for _, own := range world.Addresses {
		addr, err := netip.ParseAddr(own)
		if err != nil {
			log.Warn().Str("addr", own).Msg("world carried an unparsable address")

			continue
		}

		delete(visible, addr)
	}

	return visible
}

// visibleThrough intersects a peer's own addresses with the set this node has
// a path to, and returns them with the index of the first — which is the index
// of the ORGANIZATION the peer is seen through, since a World lists its
// addresses and its names in the same organization order.
//
// This is the org seam, on the one surface that can leak across it. A node
// holding grants in two organizations has an address and a name in each, and a
// viewer sharing only one of them has no business learning either half of the
// other: handing the peer's whole World to the netmap would publish the other
// tenant's address, and naming it after its primary organization would publish
// that tenant's existence.
//
// An index of -1 means nothing intersected, and the caller drops the peer.
func visibleThrough(world *registry.World, visible map[netip.Addr]bool) ([]string, int) {
	var (
		seen  []string
		first = -1
	)

	for index, own := range world.Addresses {
		addr, err := netip.ParseAddr(own)
		if err != nil || !visible[addr] {
			continue
		}

		if first < 0 {
			first = index
		}

		seen = append(seen, own)
	}

	return seen, first
}

// applyWorldDNS installs the search domains for every organization the node
// is named in, and the World's own records for the platform hostname.
//
// The records carry a NAME and an ADDRESS and no type (design §13): the
// pinned client ignores an extra record whose type is non-empty, so the v0
// rewrite's "AAAA" was silently dropped. Several records may share one name —
// one per organization, each naming that organization's own gateway — and
// that is the point rather than a duplication.
func applyWorldDNS(resp *tailcfg.MapResponse, world *registry.World, baseDomain string) {
	if resp.DNSConfig == nil {
		return
	}

	resp.DNSConfig.Domains = searchDomains(world.Names, baseDomain)

	records := make([]tailcfg.DNSRecord, 0, len(world.DNS))
	for _, record := range world.DNS {
		records = append(records, tailcfg.DNSRecord{Name: record.Name, Value: record.Addr})
	}

	resp.DNSConfig.ExtraRecords = records
}

// searchDomains is one domain per organization the node is named in, in the
// order the World lists them — which is the renderer's organization order, so
// a node's primary organization is searched first.
//
// baseDomain is [mapper.worldBaseDomain]: the space the World itself names,
// and the head's own dns.base_domain only where the World names none.
func searchDomains(names []registry.Name, baseDomain string) []string {
	if baseDomain == "" {
		return nil
	}

	domains := make([]string, 0, len(names))

	for _, name := range names {
		domain := name.Org + "." + baseDomain
		if !slices.Contains(domains, domain) {
			domains = append(domains, domain)
		}
	}

	return domains
}

// applyWorldFilters replaces the head's packet filter with the World's rules:
// traffic flows where a reach grant says it may and nowhere else.
//
// A path names its port. Design §8 renders an edge from a reach grant and the
// service it points at, so the port is part of the path rather than a detail
// left open, and each one becomes its own single-port range. There is no
// [tailcfg.PortRangeAny] anywhere in here: a World that lost a port would then
// render an open door in place of a closed one, which is the one failure this
// filter exists to prevent.
//
// A path whose endpoints do not parse renders nothing, exactly as
// [visibleAddresses] makes nothing visible from one. The two read the same
// field and must read it the same way: an edge that put no address in the
// visible set but still became a rule is this head guessing at what Gentility
// meant, on the surface whose whole purpose is that it does not.
func applyWorldFilters(resp *tailcfg.MapResponse, world *registry.World) {
	if resp.PacketFilters == nil {
		return
	}

	rules := make([]tailcfg.FilterRule, 0, len(world.Filters))

	for _, f := range world.Filters {
		if !readablePath(f) {
			continue
		}

		ports := portRangesForVersion(world.RendererVersion, f)

		// An empty ports list is a path to NO port, and renders nothing.
		if len(ports) == 0 {
			continue
		}

		protos, ok := filterProtos(world.RendererVersion, f)
		if !ok {
			continue
		}

		rules = append(rules, tailcfg.FilterRule{
			SrcIPs:   []string{f.Src},
			DstPorts: ports,
			IPProto:  protos,
		})
	}

	resp.PacketFilters = map[string][]tailcfg.FilterRule{"base": rules}
}

// readablePath says whether both ends of a path are prefixes this head can
// parse — the same question [visibleAddresses] asks of the same two fields.
func readablePath(f registry.Filter) bool {
	for _, prefix := range []string{f.Src, f.Dst} {
		if _, err := netip.ParsePrefix(prefix); err != nil { //nolint:noinlineerr
			log.Warn().
				Err(err).
				Str("src", f.Src).
				Str("dst", f.Dst).
				Msg("world filter carried an unparsable prefix; rendering no rule for it")

			return false
		}
	}

	return true
}

// portRangesForVersion decodes a filter's ports according to its World shape.
// In v1 each integer in Ports is a single-port range; in v2 each entry in
// PortRanges is an inclusive [first, last] range. Out-of-bounds or inverted
// entries are dropped and logged rather than guessed at.
func portRangesForVersion(version int, f registry.Filter) []tailcfg.NetPortRange {
	if version == registry.RendererVersion2 {
		ranges := make([]tailcfg.NetPortRange, 0, len(f.PortRanges))

		for _, pr := range f.PortRanges {
			first, last := pr[0], pr[1]
			if first < 0 || last < 0 || first > math.MaxUint16 || last > math.MaxUint16 || first > last {
				log.Warn().
					Int("first", first).
					Int("last", last).
					Str("dst", f.Dst).
					Msg("world filter named an invalid port range")

				continue
			}

			ranges = append(ranges, tailcfg.NetPortRange{
				IP:    f.Dst,
				Ports: tailcfg.PortRange{First: uint16(first), Last: uint16(last)},
			})
		}

		return ranges
	}

	ranges := make([]tailcfg.NetPortRange, 0, len(f.Ports))

	for _, port := range f.Ports {
		if port < 0 || port > math.MaxUint16 {
			log.Warn().
				Int("port", port).
				Str("dst", f.Dst).
				Msg("world filter named a port outside the port range")

			continue
		}

		ranges = append(ranges, tailcfg.NetPortRange{
			IP:    f.Dst,
			Ports: tailcfg.PortRange{First: uint16(port), Last: uint16(port)},
		})
	}

	return ranges
}

// filterProtos extracts the IP protocol numbers for a v2 filter. An empty list
// means nil (TCP, UDP, and ICMPv6). If a non-empty list contains only invalid
// protocol numbers, ok is false so the rule is dropped rather than widened to
// nil.
func filterProtos(version int, f registry.Filter) ([]int, bool) {
	if version != registry.RendererVersion2 || len(f.Protos) == 0 {
		return nil, true
	}

	protos := make([]int, 0, len(f.Protos))

	for _, p := range f.Protos {
		if p < 1 || p > math.MaxUint8 {
			log.Warn().
				Int("proto", p).
				Str("dst", f.Dst).
				Msg("world filter named an IP protocol outside 1..255")

			continue
		}

		protos = append(protos, p)
	}

	if len(protos) == 0 {
		return nil, false
	}

	return protos, true
}

// applyWorldDERPMap installs the relays Gentility renders from config
// (master §2.4: derp_map is configuration, passed through verbatim). A head
// left holding its own would send nodes to relays the overlay does not run.
//
// A World that carries no derp_map is not an instruction to have no relays,
// and neither is one this head cannot parse: both leave the head's own map
// standing, because a node with a stale relay list can still reach a relay and
// a node with none cannot reach anything.
func applyWorldDERPMap(resp *tailcfg.MapResponse, world *registry.World) {
	if len(world.DERPMap) == 0 {
		return
	}

	var derpMap tailcfg.DERPMap
	if err := json.Unmarshal(world.DERPMap, &derpMap); err != nil {
		log.Warn().Err(err).Msg("world carried an unreadable derp map; keeping the head's own")

		return
	}

	// An absent map, and an empty one, which are the same instruction: none
	// at all. "null" parses without error into the zero value, and
	// {"Regions":{}} parses into a non-nil map with nothing in it — so the
	// LENGTH is what has to be checked, not the nil-ness. Installing an
	// empty region set would leave every node with no relay to reach, which
	// is the one outcome this function's fallbacks exist to avoid.
	if len(derpMap.Regions) == 0 && derpMap.HomeParams == nil {
		return
	}

	resp.DERPMap = &derpMap
}

// applyWorldName names a node inside one organization: index 0 for a node
// looking at itself, since the World lists organizations in the renderer's
// order and the first is the node's primary one, and for a peer the
// organization the viewer shares with it.
//
// A node with no name for that organization keeps whatever the head gave it,
// because a name assembled from nothing is not a name.
func applyWorldName(node *tailcfg.Node, names []registry.Name, index int, baseDomain string) {
	if name := nameAt(names, index, baseDomain); name != "" {
		node.Name = name
	}
}

// nameAt is the fully-qualified name at one index of a World's names.
//
// Gentility sends the composed name in Fqdn where it has one, and that is the
// answer: the renderer is what knows what a name is made of. Composing
// "<label>.<org>.<base_domain>." here is the fallback for a Gentility that
// does not send it yet, and it needs a base domain to compose from — which is
// [mapper.worldBaseDomain]: the World's own base_domain, and the head's
// dns.base_domain only where that too is absent. Composing under the head's
// config in preference to the renderer's answer is exactly the split identity
// the top-level base_domain exists to close.
func nameAt(names []registry.Name, index int, baseDomain string) string {
	if index < 0 || index >= len(names) {
		return ""
	}

	name := names[index]
	if name.Fqdn != "" {
		return name.Fqdn
	}

	if baseDomain == "" {
		return ""
	}

	return name.Label + "." + name.Org + "." + baseDomain + "."
}

// rewriteWorldPeers keeps the peers the World's filters make visible, reading
// each one's addresses and names from that peer's own World, and records the
// rest in removed. A nil slice stays nil — deltas rely on the nil/empty
// distinction.
func (m *mapper) rewriteWorldPeers(
	peers []*tailcfg.Node,
	visible map[netip.Addr]bool,
	removed []tailcfg.NodeID,
) ([]*tailcfg.Node, []tailcfg.NodeID) {
	if peers == nil {
		return nil, removed
	}

	kept := peers[:0]

	for _, peer := range peers {
		world, fate := m.peerWorld(types.NodeID(peer.ID)) //nolint:gosec // IDs are bounded
		if fate == peerUnreached {
			// Neither kept nor announced: this round has nothing to
			// say about a peer it could not read.
			continue
		}

		if fate == peerRefused {
			removed = append(removed, peer.ID)

			continue
		}

		seen, org := visibleThrough(world, visible)
		if len(seen) == 0 {
			removed = append(removed, peer.ID)

			continue
		}

		applyWorldAddresses(peer, seen)
		applyWorldName(peer, world.Names, org, m.worldBaseDomain(world))
		kept = append(kept, peer)
	}

	return kept, removed
}

// keepVisiblePatches drops a delta for a peer the World does not make
// visible. A patch names a peer the client already holds, so it is judged by
// the same rule the peer itself was, and never by whether it happens to
// appear in this response.
func (m *mapper) keepVisiblePatches(
	patches []*tailcfg.PeerChange,
	visible map[netip.Addr]bool,
) []*tailcfg.PeerChange {
	if len(patches) == 0 {
		return patches
	}

	kept := patches[:0]

	for _, patch := range patches {
		world, _ := m.peerWorld(types.NodeID(patch.NodeID)) //nolint:gosec // IDs are bounded
		if world == nil {
			continue
		}

		if seen, _ := visibleThrough(world, visible); len(seen) > 0 {
			kept = append(kept, patch)
		}
	}

	return kept
}

// applyWorldAddresses gives a node exactly the addresses its World names, as
// /128s, and makes them the whole of its AllowedIPs.
//
// # There are no headscale-owned routes to preserve
//
// The v0 rewrite kept every non-self prefix the head had put in AllowedIPs —
// subnet routes and exit-node advertisements. The World is the only source of
// a node's addressing (design §4), and Gentility renders no routes: a reach
// grant renders a /128-to-/128 path with a port, and nothing else. So there is
// nothing left here to preserve, and what the old code preserved was the
// node's own claim about what it could route.
//
// That claim is ignored rather than approved: a client is free to advertise
// `--advertise-routes` or an exit node, and this head simply never renders it.
// Keeping it would let a node widen its own reach by asking, on a surface
// whose entire point is that reach comes from a grant.
func applyWorldAddresses(node *tailcfg.Node, addrs []string) {
	selfPrefixes := make([]netip.Prefix, 0, len(addrs))

	for _, a := range addrs {
		addr, err := netip.ParseAddr(a)
		if err != nil {
			log.Warn().Str("addr", a).Msg("registry world contained unparsable address")

			continue
		}

		selfPrefixes = append(selfPrefixes, netip.PrefixFrom(addr, addr.BitLen()))
	}

	node.Addresses = selfPrefixes
	node.AllowedIPs = selfPrefixes
}
