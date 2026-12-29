package state

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/juanfont/headscale/hscontrol/registry"
	"github.com/juanfont/headscale/hscontrol/types"
	"github.com/juanfont/headscale/hscontrol/util/zlog/zf"
	"github.com/rs/zerolog/log"
	"tailscale.com/types/key"
)

// RegistryHook is called inside the node write's transaction. A registration
// is not committed on the head until Gentility has recorded it (design §4
// channels 3 and 4): a refusal returns an error, the gorm transaction rolls
// back, and the node never existed.
//
// It is an interface so the head can run without one. A deployment with no
// registry.url installs none, and both call sites are then upstream headscale
// unchanged.
type RegistryHook interface {
	// Registered reports an enrollment and answers with the World
	// Gentility had for it, if any. It does NOT cache that World: the
	// call is made from inside a transaction that may still roll back,
	// and a document cached for a node the head then never committed is
	// a document about nothing. [RegistryHook.SeedWorld] is the second
	// half, and the caller makes it after the commit.
	Registered(ctx context.Context, r registry.Registration) (*registry.World, error)

	Rotated(ctx context.Context, r registry.Rotation) error

	// SeedWorld puts a World where the head's map builds will find it.
	SeedWorld(nodeID types.NodeID, world *registry.World)
}

// WorldSeeder takes the World that came back with a registration and puts it
// where the head's map builds will find it. [mapper.Batcher.SeedWorld] is the
// implementation; it is a function here because [State] has no business
// knowing what a World cache is, only that a document arrived for a node.
type WorldSeeder func(types.NodeID, *registry.World)

// registryCallbacks is the [RegistryHook] a head with a registry.url runs:
// Gentility over HTTP, plus where a World goes.
type registryCallbacks struct {
	client *registry.Client
	seed   WorldSeeder
}

// NewRegistryHook wires the two callbacks to a Gentility. seed may be nil,
// which discards the World a registration answers with — the change stream
// delivers it again on the next render.
func NewRegistryHook(client *registry.Client, seed WorldSeeder) RegistryHook {
	return &registryCallbacks{client: client, seed: seed}
}

func (h *registryCallbacks) Registered(
	ctx context.Context,
	r registry.Registration,
) (*registry.World, error) {
	result, err := h.client.Register(ctx, r)
	if err != nil {
		return nil, err
	}

	return result.World, nil
}

func (h *registryCallbacks) SeedWorld(nodeID types.NodeID, world *registry.World) {
	if h.seed == nil || world == nil {
		return
	}

	h.seed(nodeID, world)
}

func (h *registryCallbacks) Rotated(ctx context.Context, r registry.Rotation) error {
	return h.client.Rotate(ctx, r)
}

// ErrRegistryPreAuthKeyOnly refuses an enrollment registry mode cannot report.
//
// Design §4 channel 3 identifies an enrollment by the pre-auth key id
// Gentility minted through the head's own API (§2.3), and there is no other
// name for one. An interactive registration — gRPC `headscale nodes register`
// or an OIDC callback — carries no such key, so [State.recordRegistration]
// would report nothing and the head would commit a node Gentility has never
// heard of: unreported, never rendered, served no World, and refused as an
// unknown node by every map build for the whole of its life.
//
// Refusing at the point of creation is the honest answer. The alternative is a
// node that exists and does not work, which is the failure this whole channel
// is built to make impossible.
var ErrRegistryPreAuthKeyOnly = errors.New("registry mode: enrollment is by pre-auth key only")

// ErrRegistryInteractiveRotation refuses a node key rotation registry mode
// cannot record.
//
// [State.applyAuthNodeUpdate] rotates a node's key to whatever the client
// supplied, and it is reachable ONLY from [State.HandleNodeFromAuthPath] —
// whose only two callers are grpcv1.go's RegisterNode and oidc.go's
// handleRegistration. Neither holds a pre-auth key, and neither is an
// enrollment: the node already exists, so there is nothing to register and
// only a key to move.
//
// It refuses rather than calling [State.recordRotation], for consistency with
// [ErrRegistryPreAuthKeyOnly] rather than out of any difficulty. Registry mode
// admits nodes by pre-auth key alone, and the re-registration path in
// [State.HandleNodeFromPreAuthKey] — which does hold one — is where a rotation
// belongs and where channel 4 records it. Letting the interactive path rotate
// a key would leave a second, unreported way for a node's identity to move.
var ErrRegistryInteractiveRotation = errors.New(
	"registry mode: a node key rotation must be presented with a pre-auth key",
)

// ErrRegistryNotRecorded is a registration, or a rotation, that the head did not
// keep because the registry did not record it, and did not refuse it either.
// What it wraps says why. It is for the log.
var ErrRegistryNotRecorded = errors.New("the registry did not record the registration")

// registryMode says whether this head is one Gentility is authoritative for.
// A head with no registry.url installs no hook and is upstream headscale, so
// none of the refusals above apply to it.
func (s *State) registryMode() bool {
	return s.registry != nil
}

// SetRegistryHook installs the callbacks Gentility is recorded through. It is
// called once at boot, before the head serves anything, because the two call
// sites read it without a lock: a head either has a registry for the whole of
// its run or it does not.
func (s *State) SetRegistryHook(hook RegistryHook) {
	s.registry = hook
}

// registryCallsTimeout bounds the calls of the registry made inside one write.
// One call waits five seconds at the most for the head's budget and
// [registry.Client] deadlines the call itself at five. Where a call the
// registry did not answer is sent again first there are two or three, and they
// share the ten seconds one could take: a write is held open no longer for it.
const registryCallsTimeout = 10 * time.Second

// registryCalls is the context the calls inside one write are made under.
//
// From context.Background rather than a request context: what is being bounded
// is a database transaction the head has open, and a client that hangs up
// mid-registration must not leave the head and Gentility disagreeing about
// whether the node exists.
func registryCalls() (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.Background(), registryCallsTimeout)
}

// recordRegistration reports a pre-auth-key registration to Gentility from
// inside the write that allocated the node id (design §4 channel 3). The
// caller returns its error, which rolls the row back.
//
// Only a pre-auth-key registration is reported: an enrollment is what the
// pre-auth key id identifies, and an interactive or OIDC registration has
// none.
//
// If this machine registered with this key before and that got no answer, the
// node key it had then is registered again, under this node's id, and rotated
// to the one it has now. See [unansweredCalls]. If the registry refuses it, no
// other call is made and it stays remembered: the refusal may be of the id, and
// the next attempt has another.
//
// It is never passed over, however often it is answered 5xx. The registry may
// have it, and then refuses the key for good once it is registered under
// another node key.
//
// It answers as well what Gentility may have recorded by the time it returns,
// for the caller to remember if the write is not committed.
func (s *State) recordRegistration(
	params newNodeParams,
	nodeID types.NodeID,
) (*registry.World, unansweredRegistration, error) {
	var none unansweredRegistration

	if s.registry == nil || params.PreAuthKey == nil {
		// Nothing here can say whose key this is.
		if params.ComputerListener {
			return nil, none, errNotAComputer
		}

		return nil, none, nil
	}

	ctx, cancel := registryCalls()
	defer cancel()

	sent := unansweredRegistration{machine: params.MachineKey, nodeKey: params.NodeKey}

	before, again := s.calls.registration(params.PreAuthKey, params.MachineKey, time.Now())
	if again {
		sent = before

		log.Info().
			Uint64(zf.NodeID, nodeID.Uint64()).
			Str(zf.MachineKey, params.MachineKey.ShortString()).
			Str(zf.NodeKeyExisting, before.nodeKey.ShortString()).
			Str(zf.NodeKeyRequest, params.NodeKey.ShortString()).
			Uint64(zf.AuthKeyID, params.PreAuthKey.ID).
			Msg("The registry did not answer this machine's last registration: sending that one again first")
	}

	world, err := s.registry.Registered(ctx, registry.Registration{
		PreauthKeyID: strconv.FormatUint(params.PreAuthKey.ID, 10),
		NodeKey:      sent.nodeKey.String(),
		MachineKey:   params.MachineKey.String(),
		HeadNodeID:   registry.NodeID(nodeID.Uint64()),

		ComputerListener: params.ComputerListener,
	})
	if err != nil {
		if !mayBeRecorded(err) {
			sent = none
		}

		return nil, sent, registrationRefusal(err)
	}

	sent.moved, err = s.recordMoves(ctx, nodeID, sent.moved, sent.nodeKey, params.NodeKey)
	if err != nil {
		return nil, sent, rotationRefusal(err)
	}

	// A World rendered before the rotation is one for another node key. The
	// change stream names the node when there is one for this.
	if !sent.moved.isZero() {
		world = nil
	}

	return world, sent, nil
}

// seedWorld caches the World a registration answered with, under the id the
// head kept. It is called AFTER the write commits: a World cached from inside
// the transaction would outlive a rollback, and the head would then serve a
// document for a node that never existed until the entry aged out.
//
// The id is passed rather than parsed back out of the payload, so there is no
// case where a World cannot be attributed to the node it was fetched for.
func (s *State) seedWorld(nodeID types.NodeID, world *registry.World) {
	if s.registry == nil || world == nil {
		return
	}

	s.registry.SeedWorld(nodeID, world)
}

// registrationRefusal says how the client hears about it.
//
// A refusal is FINAL — §2.3's 404, 410, 409 and 403 on register all mean the
// binding contradicts what Gentility holds — so it is reported the way every
// other bad pre-auth key is, as a [types.PAKError] that auth.go turns into a
// 401 carrying the reason. A client that retried one would only be refused
// again.
//
// Anything else is transient: an unreachable Gentility, a 5xx, a timeout. The
// write is rolled back either way, but it surfaces as a plain error — a 500 —
// because the client SHOULD retry, and register is idempotent by content so a
// retry after a lost response records nothing twice.
func registrationRefusal(err error) error {
	switch {
	case errors.Is(err, registry.ErrUnknownKey):
		return fmt.Errorf("%w: %w", types.PAKError("invalid authkey"), err)
	case errors.Is(err, registry.ErrExpired):
		return fmt.Errorf("%w: %w", types.PAKError("authkey expired"), err)
	case errors.Is(err, registry.ErrRefused):
		return fmt.Errorf("%w: %w", types.PAKError("registration refused by the registry"), err)
	case errors.Is(err, registry.ErrNotAComputer):
		return fmt.Errorf("%w: %w", errNotAComputer, err)
	case errors.Is(err, registry.ErrCompromised):
		return fmt.Errorf("%w: %w", types.PAKError("authkey is bound to a different machine"), err)
	default:
		return fmt.Errorf("%w: recording registration: %w", ErrRegistryNotRecorded, err)
	}
}

// recordRotation reports a node key rotation to Gentility from inside the
// write that applies it (design §4 channel 4). The caller returns its error,
// which rolls the update back — row and NodeStore alike.
//
// Idempotent on the new key: a retry after a lost response offers the same
// (old, new) pair and is answered 204 again, so a head whose transaction
// failed simply tries the whole thing once more. A retry to another new key is
// not, so a rotation of this node that got no answer is sent again first, and
// this one from the node key that one named. See [unansweredCalls].
//
// It answers as well the last rotation Gentility may have recorded by the time
// it returns, for the caller to remember if the write is not committed.
func (s *State) recordRotation(
	nodeID types.NodeID,
	pak *types.PreAuthKey,
	oldKey, newKey key.NodePublic,
) (nodeKeyMove, error) {
	if s.registry == nil {
		return nodeKeyMove{}, nil
	}

	ctx, cancel := registryCalls()
	defer cancel()

	before := s.calls.rotation(nodeID, time.Now())
	if !before.isZero() {
		log.Info().
			Uint64(zf.NodeID, nodeID.Uint64()).
			Str(zf.NodeKeyExisting, before.to.ShortString()).
			Str(zf.NodeKeyRequest, newKey.ShortString()).
			Uint64(zf.AuthKeyID, pak.ID).
			Msg("The registry did not answer this node's last rotation: sending that one again first")
	}

	moved, err := s.recordMoves(ctx, nodeID, before, oldKey, newKey)
	if err != nil {
		return moved, rotationRefusal(err)
	}

	return moved, nil
}

// recordMoves has Gentility move a node to the node key `to`. before is the
// last rotation of it that may be recorded, and is sent again first. from is
// the node key Gentility has for the node where there is none.
//
// before is passed over, and `to` is sent from the node key before it, in two
// cases. The registry refused it: it is not recorded, and whether the registry
// takes the new one is for the registry to say. Or it has been answered 5xx
// [maxFailedResends] times in a row. Not where `to` is one of its own two node keys: the
// one it names would be the same call again, and for the one before it there
// would be no call to make, and nothing to say which of the two the registry
// has.
//
// It answers the last rotation that may be recorded now. One that may be
// recorded has only two outcomes, and after it is accepted only one, so the
// last is all there is to remember. One that was passed over for its 5xx is still
// the one to remember if the registry did not judge the new one either: it is
// the registry that is failing then, and not the call.
func (s *State) recordMoves(
	ctx context.Context,
	nodeID types.NodeID,
	before nodeKeyMove,
	from, to key.NodePublic,
) (nodeKeyMove, error) {
	// Whether before is passed over with nothing known of it.
	unsettled := false

	if !before.isZero() {
		err := s.sendMove(ctx, nodeID, before)
		if answeredServerError(err) {
			before.failed++
			unsettled = before.failed >= maxFailedResends
		} else {
			before.failed = 0
		}

		switch {
		case err == nil:
			from = before.to
		case to != before.from && to != before.to &&
			(unsettled || errors.Is(err, registry.ErrRefused)):
			logPassedOver(nodeID, before.to, to, err)

			from = before.from
		default:
			return before, err
		}
	}

	if from == to {
		return before, nil
	}

	move := nodeKeyMove{from: from, to: to}

	err := s.sendMove(ctx, nodeID, move)
	if !mayBeRecorded(err) || (unsettled && registryDidNotJudge(err)) {
		return before, err
	}

	return move, err
}

// logPassedOver logs that the registry did not accept a call sent again, and
// that the one the device asks for now is sent without it.
func logPassedOver(nodeID types.NodeID, before, now key.NodePublic, err error) {
	log.Warn().
		Err(err).
		Uint64(zf.NodeID, nodeID.Uint64()).
		Str(zf.NodeKeyExisting, before.ShortString()).
		Str(zf.NodeKeyRequest, now.ShortString()).
		Msg("The registry does not accept the call sent again: sending the new one without it")
}

func (s *State) sendMove(ctx context.Context, nodeID types.NodeID, move nodeKeyMove) error {
	return s.registry.Rotated(ctx, registry.Rotation{
		HeadNodeID: registry.NodeID(nodeID.Uint64()),
		OldKey:     move.from.String(),
		NewKey:     move.to.String(),
	})
}

// rotationRefusal is [registrationRefusal]'s counterpart for §2.3's rotate
// column, which has two refusals rather than four and the same rule behind
// them: a contradiction of the record is final and is reported to the client,
// anything else is transient and is retried.
func rotationRefusal(err error) error {
	switch {
	case errors.Is(err, registry.ErrUnknownNode):
		return fmt.Errorf("%w: %w", types.PAKError("the registry does not know this node"), err)
	case errors.Is(err, registry.ErrRefused):
		return fmt.Errorf("%w: %w", types.PAKError("node key rotation refused by the registry"), err)
	default:
		return fmt.Errorf("%w: recording node key rotation: %w", ErrRegistryNotRecorded, err)
	}
}
