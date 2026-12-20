package registry

import (
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
)

// NodeID renders a head node id the way this channel names one: the decimal
// form of the id the head allocated for the node.
//
// It is the key of every call here — the World is fetched by it, and the
// registration callback reports it — because it is the one name for a node
// that does not move. A node key rotates; a document keyed by one would move
// when nothing about the node did.
//
// The id therefore has to EXIST before the head talks about the node at all,
// which is why the registration callback belongs inside the write that
// allocates it and after the insert, not before and not after the commit.
func NodeID(id uint64) string {
	return strconv.FormatUint(id, 10)
}

// World is the document Gentility renders for one head node and the head
// rewrites its netmaps from. v1; see
// docs/plans/2026-08-28-overlay-phase1-master.md §2.4 in the Gentility repo,
// rendered by Gentility.Overlay.Render.world_for/6.
//
// A consumer refuses a RendererVersion it does not know: the version is the
// shape of this document, not of a row, so a head that has not been taught the
// next one has nothing it can safely rewrite from.
//
// There is no Peers array, by design. The visible peer set is derived from
// Filters — every address appearing as a filter's Src or Dst, minus this
// node's own Addresses — and each peer's addresses and names come from that
// peer's own World, which the head fetches by head node id and caches.
type World struct {
	RendererVersion int    `json:"renderer_version"`
	Revision        int64  `json:"revision"`
	HeadNodeID      string `json:"head_node_id"`

	// BaseDomain is the name space this document's names live in, carried
	// at the top level because the head needs the space ITSELF — the search
	// domains it hands a client are one per organization under it — and
	// deriving it back out of an Fqdn would be a second answer to what the
	// base domain is.
	//
	// It is the renderer's answer and it wins: the head's own
	// dns.base_domain stands in only for a Gentility that does not send one
	// yet. The two must be equal (config-example says so), and a head that
	// meets a World disagreeing with its config says so once, at Error.
	BaseDomain string `json:"base_domain"`

	Addresses []string `json:"addresses"`
	Names     []Name   `json:"names"`
	DNS       []Record `json:"dns"`
	Filters   []Filter `json:"filters"`

	// DERPMap is configuration, passed through verbatim rather than
	// re-derived here.
	//
	// omitempty because this document is not only decoded: the head writes
	// its World cache back to disk, and without it an absent map would come
	// back off the disk as the four bytes "null" rather than as absent.
	// Nothing downstream can tell the two apart, but a cache that does not
	// round-trip exactly is a cache nobody can compare against the wire.
	DERPMap json.RawMessage `json:"derp_map,omitempty"`

	// Computer is true on the World of a computer's own node and absent
	// from every other. It is the only node a session from the computer
	// listener may carry; see [Registration.ComputerListener].
	Computer bool `json:"computer,omitempty"`
}

// RendererVersion1 and RendererVersion2 are the World shapes this head
// understands. v1 carries per-port filter lists; v2 adds inclusive port ranges
// and optional IP protocol lists.
const (
	RendererVersion1 = 1
	RendererVersion2 = 2
)

// Name is a node's label inside one organization. A node holding grants in
// several organizations is named separately in each, and Names is in the same
// organization order as Addresses: the name at index i is the name the node
// answers to at the address at index i. That pairing is what lets the head
// show a peer only under the organization it shares with the viewer.
//
// Fqdn is the fully-qualified name Gentility composed. Prefer it where it is
// present: the renderer is what knows what a name is made of. It is omitted by
// a Gentility that does not send one yet, and the head then composes
// "<label>.<org>.<base_domain>." for itself.
type Name struct {
	Org   string `json:"org"`
	Label string `json:"label"`
	Fqdn  string `json:"fqdn,omitempty"`
}

// Record is a DNS record for the platform hostname. Several records may carry
// the SAME name with different addresses — one per organization the node holds
// a live grant in — and that is the point rather than a duplication: the
// client picks its source address by the destination's /64, so each answer is
// dialled out of the organization whose gateway it names.
//
// Type is empty by design (design §13): the pinned client ignores a record
// whose type is non-empty, which is why the v0 rewrite's "AAAA" was wrong.
type Record struct {
	Name string `json:"name"`
	Addr string `json:"addr"`
	Type string `json:"type,omitempty"`
}

// ErrInvalidPortRange is returned when a World v2 port range JSON array does
// not have exactly two elements.
var ErrInvalidPortRange = errors.New("registry: port range must have 2 elements")

// PortRange is an inclusive [first, last] port range on a v2 World filter.
type PortRange [2]int

// UnmarshalJSON requires a two-element JSON array so a malformed range is
// rejected rather than silently zero-filled or truncated.
func (r *PortRange) UnmarshalJSON(data []byte) error {
	var elems []int

	err := json.Unmarshal(data, &elems)
	if err != nil {
		return err
	}

	if len(elems) != 2 {
		return fmt.Errorf("%w, got %d", ErrInvalidPortRange, len(elems))
	}

	r[0], r[1] = elems[0], elems[1]

	return nil
}

// Filter is one rendered path: a /128 source, a /128 destination, and the
// ports (and optional IP protocols) it may reach. In v1, Ports lists single
// port numbers; in v2, PortRanges lists inclusive [first, last] ranges and
// Protos optionally restricts IP protocol numbers (omitted means TCP, UDP, and
// ICMPv6, matching [tailcfg.FilterRule.IPProto]). An empty port list is a path
// to no port rather than a path to any.
type Filter struct {
	Src        string      `json:"src"`
	Dst        string      `json:"dst"`
	Ports      []int       `json:"ports,omitempty"`
	PortRanges []PortRange `json:"port_ranges,omitempty"`
	Protos     []int       `json:"protos,omitempty"`
}

// Change is one event on the change stream: which change, whose World, and
// which revision of it. The World itself is fetched back by head node id — a
// payload here would be a second, unordered copy of a stream whose only value
// is that it is ordered.
type Change struct {
	Kind          string `json:"kind,omitempty"`
	Seq           int64  `json:"seq"`
	HeadNodeID    string `json:"head_node_id"`
	WorldRevision int64  `json:"world_revision"`
}

// Registration is the callback the head makes from inside its own write
// transaction, before the node row is committed (design §4 channel 3).
// HeadNodeID is the id the head has just allocated, which is why the call
// belongs after the insert and inside the transaction.
//
// # PreauthKeyID is the head's own key id, in decimal
//
// Gentility created that pre-auth key through the head's API (§2.3) and stored
// the id the head answered with, so it looks the enrollment up by that id and
// by nothing else. It is [types.PreAuthKey.ID] — a uint64 — rendered decimal:
// B7 passes params.PreAuthKey.ID and not the key's secret, its prefix, or the
// user it belongs to. A registration carrying anything else is a 404
// [ErrUnknownKey] however valid the key itself is.
type Registration struct {
	PreauthKeyID string `json:"preauth_key_id"`
	NodeKey      string `json:"node_key"`
	MachineKey   string `json:"machine_key"`
	HeadNodeID   string `json:"head_node_id"`

	// ComputerListener is true when the registration arrived on a session
	// from the computer listener, and absent otherwise. Gentility then
	// accepts only a key that is a computer's own, and answers any other
	// with [ErrNotAComputer].
	ComputerListener bool `json:"computer_listener,omitempty"`
}

// RegistrationResult is what Gentility records for a registration.
//
// World is nil whenever Gentility had none to give — a first registration
// whose render is queued in the transaction that has just committed, or a
// rebind whose stored World still names the head node id the head has just
// abandoned. Neither is a failure: the change stream delivers the real
// document when the render lands.
type RegistrationResult struct {
	NodeID string `json:"node_id"`
	World  *World `json:"world"`
}

// Rotation is the callback for a node key rotation, made inside the same
// transaction as the update it records.
type Rotation struct {
	HeadNodeID string `json:"head_node_id"`
	OldKey     string `json:"old_key"`
	NewKey     string `json:"new_key"`
}
