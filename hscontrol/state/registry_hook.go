package state

import (
	"context"
	"errors"
	"fmt"
	"strconv"

	"github.com/juanfont/headscale/hscontrol/registry"
	"github.com/juanfont/headscale/hscontrol/types"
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

// recordRegistration reports a pre-auth-key registration to Gentility from
// inside the write that allocated the node id (design §4 channel 3). The
// caller returns its error, which rolls the row back.
//
// Only a pre-auth-key registration is reported: an enrollment is what the
// pre-auth key id identifies, and an interactive or OIDC registration has
// none.
func (s *State) recordRegistration(
	params newNodeParams,
	nodeID types.NodeID,
) (*registry.World, error) {
	if s.registry == nil || params.PreAuthKey == nil {
		// Nothing here can say whose key this is.
		if params.ComputerListener {
			return nil, errNotAComputer
		}

		return nil, nil //nolint:nilnil // no registry, no world
	}

	// context.Background rather than a request context: what is being
	// bounded here is a database transaction the head has open, and the
	// call is already bounded for exactly that reason. It waits five
	// seconds at the most for the head's budget of calls, and
	// [registry.Client] then deadlines the call itself at five, so the
	// transaction is held open for ten seconds at the most. A client that
	// hangs up mid-registration must not leave the head and Gentility
	// disagreeing about whether the node exists.
	world, err := s.registry.Registered(context.Background(), registry.Registration{
		PreauthKeyID: strconv.FormatUint(params.PreAuthKey.ID, 10),
		NodeKey:      params.NodeKey.String(),
		MachineKey:   params.MachineKey.String(),
		HeadNodeID:   registry.NodeID(nodeID.Uint64()),

		ComputerListener: params.ComputerListener,
	})
	if err != nil {
		return nil, registrationRefusal(err)
	}

	return world, nil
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
		return fmt.Errorf("recording registration: %w", err)
	}
}

// recordRotation reports a node key rotation to Gentility from inside the
// write that applies it (design §4 channel 4). The caller returns its error,
// which rolls the update back — row and NodeStore alike.
//
// Idempotent on the new key: a retry after a lost response offers the same
// (old, new) pair and is answered 204 again, so a head whose transaction
// failed simply tries the whole thing once more.
func (s *State) recordRotation(nodeID types.NodeID, oldKey, newKey key.NodePublic) error {
	if s.registry == nil {
		return nil
	}

	err := s.registry.Rotated(context.Background(), registry.Rotation{
		HeadNodeID: registry.NodeID(nodeID.Uint64()),
		OldKey:     oldKey.String(),
		NewKey:     newKey.String(),
	})
	if err != nil {
		return rotationRefusal(err)
	}

	return nil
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
		return fmt.Errorf("recording node key rotation: %w", err)
	}
}
