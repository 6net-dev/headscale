package state

import (
	"context"
	"database/sql"
	"errors"
	"net/netip"
	"sync"
	"testing"

	"github.com/juanfont/headscale/hscontrol/registry"
	"github.com/juanfont/headscale/hscontrol/types"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
	"tailscale.com/types/key"
)

// # An address taken for a registration that is undone is given to a later one
//
// The head takes a node's addresses before it writes the node. It gives them
// back where it knows that the node was not written.

func requireIPs(t *testing.T, node types.NodeView, want ...string) {
	t.Helper()

	got := node.IPs()
	require.Len(t, got, len(want))

	for i, ip := range want {
		require.Equal(t, netip.MustParseAddr(ip), got[i])
	}
}

// TestUndoneRegistrationGivesItsAddressesBack: the write of a registration is
// undone. The next machine has the addresses that were taken for it, and the
// first machine has the ones after them.
func TestUndoneRegistrationGivesItsAddressesBack(t *testing.T) {
	outcomes := map[string]idOutcome{
		"the registry said yes":          idUnreadable,
		"recorded, and no answer":        idDropped,
		"recorded, and answered 500":     idFailed,
		"not recorded, and answered 503": idNotRecorded,
		"the registry refused":           idRefused,
	}

	for name, outcome := range outcomes {
		t.Run(name, func(t *testing.T) {
			h := newSendingHead(t)
			first, second := h.device(t), h.device(t)

			h.r.next(outcome, outcome, outcome)

			for range 3 {
				_, err := h.register(first)
				require.Error(t, err)
			}

			assertNoNodes(t, h.s)

			node, err := h.register(second)
			require.NoError(t, err)
			requireIPs(t, node, "100.64.0.1", "fd7a:115c:a1e0::1")

			node, err = h.register(first)
			require.NoError(t, err)
			requireIPs(t, node, "100.64.0.2", "fd7a:115c:a1e0::2")
		})
	}
}

// TestUndoneRegistrationsAtOnceGiveTheirAddressesBack: machines register
// together and some are undone. No address is two nodes', and when all have
// registered there is no gap.
func TestUndoneRegistrationsAtOnceGiveTheirAddressesBack(t *testing.T) {
	const machines = 16

	h := newSendingHead(t)
	devices := make([]device, machines)
	outcomes := make([]idOutcome, machines)

	for i := range devices {
		devices[i] = h.device(t)

		if i%2 == 0 {
			outcomes[i] = idDropped
		}
	}

	h.r.next(outcomes...)

	errs := make([]error, machines)

	var wg sync.WaitGroup

	for i := range devices {
		wg.Go(func() { _, errs[i] = h.register(devices[i]) })
	}

	wg.Wait()

	undone := 0

	for i, err := range errs {
		if err == nil {
			continue
		}

		undone++

		_, err := h.register(devices[i])
		require.NoError(t, err)
	}

	require.Equal(t, machines/2, undone)

	seen := map[netip.Addr]bool{}

	for _, node := range h.s.ListNodes().All() {
		for _, ip := range node.IPs() {
			require.False(t, seen[ip], "%s is two nodes'", ip)
			seen[ip] = true
		}
	}

	ip4, ip6 := netip.MustParseAddr("100.64.0.0"), netip.MustParseAddr("fd7a:115c:a1e0::")
	for range machines {
		ip4, ip6 = ip4.Next(), ip6.Next()
		require.True(t, seen[ip4], "%s is no node's", ip4)
		require.True(t, seen[ip6], "%s is no node's", ip6)
	}
}

// TestUndoneRegistrationUnderTheRandomStrategy: with two addresses for
// nodes in each prefix, registrations that are undone leave them for two nodes.
func TestUndoneRegistrationUnderTheRandomStrategy(t *testing.T) {
	r := newIDRegistry(t)

	cfg := persistTestConfig(t.TempDir() + "/headscale.db")
	cfg.PrefixV4 = new(netip.MustParsePrefix("100.64.0.0/30"))
	cfg.PrefixV6 = new(netip.MustParsePrefix("fd7a:115c:a1e0::/126"))
	cfg.IPAllocation = types.IPAllocationStrategyRandom

	s, err := NewState(cfg)
	require.NoError(t, err)
	t.Cleanup(func() { _ = s.Close() })

	s.SetRegistryHook(NewRegistryHook(registry.New(r.server.URL, "test-bearer"), nil))

	h := &sendingHead{s: s, r: r, user: s.CreateUserForTest("random-user")}
	d := h.device(t)

	h.r.next(idRefused, idDropped, idFailed, idNotRecorded)

	for range 4 {
		_, err := h.register(d)
		require.Error(t, err)
	}

	for range 2 {
		_, err := h.register(h.device(t))
		require.NoError(t, err)
	}
}

// TestUnreservedIDGivesTheAddressesBack: the head cannot reserve an id for the
// node, so it writes none.
func TestUnreservedIDGivesTheAddressesBack(t *testing.T) {
	h := newSendingHead(t)
	reserve := refuseReservations(t, h.s)

	_, err := h.register(h.device(t))
	require.ErrorIs(t, err, errNotReserved)

	reserve()

	node, err := h.register(h.device(t))
	require.NoError(t, err)
	requireIPs(t, node, "100.64.0.1", "fd7a:115c:a1e0::1")
}

// TestUnwrittenNodeGivesTheAddressesBack: the database refuses the node, on a
// head with no registry.
func TestUnwrittenNodeGivesTheAddressesBack(t *testing.T) {
	s, pak, _ := registryTestState(t, nil)

	register := func() (types.NodeView, error) {
		node, _, err := s.HandleNodeFromPreAuthKey(
			registerRequest(pak, key.NewNode().Public()), key.NewMachine().Public(),
		)

		return node, err
	}

	require.NoError(t, s.db.DB.Exec(`CREATE TRIGGER undo AFTER INSERT ON nodes
		BEGIN SELECT RAISE(ABORT, 'undone'); END`).Error)

	_, err := register()
	require.ErrorContains(t, err, "undone")
	require.NoError(t, s.db.DB.Exec(`DROP TRIGGER undo`).Error)

	node, err := register()
	require.NoError(t, err)
	requireIPs(t, node, "100.64.0.1", "fd7a:115c:a1e0::1")
}

// TestFailedCommitKeepsTheAddresses: an error from a commit does not say that
// the node was not written. Its addresses stay taken until the head starts
// again, and reads from the database which ones are.
func TestFailedCommitKeepsTheAddresses(t *testing.T) {
	h := newSendingHead(t)

	mend := failCommits(t, h.s, "INSERT")

	_, err := h.register(h.device(t))
	require.ErrorContains(t, err, "FOREIGN KEY")

	mend()

	node, err := h.register(h.device(t))
	require.NoError(t, err)
	requireIPs(t, node, "100.64.0.2", "fd7a:115c:a1e0::2")

	h.restart(t)

	node, err = h.register(h.device(t))
	require.NoError(t, err)
	requireIPs(t, node, "100.64.0.1", "fd7a:115c:a1e0::1")
}

var errNoCommitAnswer = errors.New("no answer to the commit")

// unansweredCommits is a database whose commits happen and return
// [errNoCommitAnswer].
type unansweredCommits struct{ *sql.DB }

func (u unansweredCommits) BeginTx(ctx context.Context, opts *sql.TxOptions) (gorm.ConnPool, error) {
	tx, err := u.DB.BeginTx(ctx, opts)
	if err != nil {
		return nil, err
	}

	return &unansweredTx{tx}, nil
}

type unansweredTx struct{ *sql.Tx }

func (u *unansweredTx) Commit() error {
	err := u.Tx.Commit()
	if err != nil {
		return err
	}

	return errNoCommitAnswer
}

// TestUnansweredCommitKeepsTheAddresses: the node was written, and the head has
// an error for it. The node has its addresses, and the next one has others.
func TestUnansweredCommitKeepsTheAddresses(t *testing.T) {
	s, pak, _ := registryTestState(t, nil)

	register := func() (types.NodeView, error) {
		node, _, err := s.HandleNodeFromPreAuthKey(
			registerRequest(pak, key.NewNode().Public()), key.NewMachine().Public(),
		)

		return node, err
	}

	answered := s.db.DB.Statement.ConnPool
	conns, err := s.db.DB.DB()
	require.NoError(t, err)

	s.db.DB.Statement.ConnPool = unansweredCommits{conns}
	_, err = register()
	s.db.DB.Statement.ConnPool = answered

	require.ErrorIs(t, err, errNoCommitAnswer)

	rows, err := s.db.ListNodes()
	require.NoError(t, err)
	require.Len(t, rows, 1)
	requireIPs(t, rows[0].View(), "100.64.0.1", "fd7a:115c:a1e0::1")

	node, err := register()
	require.NoError(t, err)
	requireIPs(t, node, "100.64.0.2", "fd7a:115c:a1e0::2")
}

// TestDeletedNodesAddressesAreNotTheNextOnes: the addresses of a node that was
// deleted are not given to the next machine, also where a registration is
// undone in between.
func TestDeletedNodesAddressesAreNotTheNextOnes(t *testing.T) {
	h := newSendingHead(t)

	node, err := h.register(h.device(t))
	require.NoError(t, err)
	requireIPs(t, node, "100.64.0.1", "fd7a:115c:a1e0::1")

	_, err = h.s.DeleteNode(node)
	require.NoError(t, err)

	h.r.next(idRefused)

	_, err = h.register(h.device(t))
	require.Error(t, err)

	node, err = h.register(h.device(t))
	require.NoError(t, err)
	requireIPs(t, node, "100.64.0.2", "fd7a:115c:a1e0::2")
}
