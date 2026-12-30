package db

import (
	"net/netip"
	"sync"
	"testing"

	"github.com/juanfont/headscale/hscontrol/types"
	"github.com/stretchr/testify/require"
)

// # Addresses that no node was given
//
// An address taken for a node that was not written is given back, and is for
// a later node. See [IPAllocator.GiveBack].

func giveBackAllocator(
	t *testing.T,
	prefix4, prefix6 string,
	strategy types.IPAllocationStrategy,
) *IPAllocator {
	t.Helper()

	parse := func(s string) *netip.Prefix {
		if s == "" {
			return nil
		}

		return new(netip.MustParsePrefix(s))
	}

	alloc, err := NewIPAllocator(nil, parse(prefix4), parse(prefix6), strategy)
	require.NoError(t, err)

	return alloc
}

func nextIPs(t *testing.T, alloc *IPAllocator) []netip.Addr {
	t.Helper()

	ip4, ip6, err := alloc.Next()
	require.NoError(t, err)

	return (&types.Node{IPv4: ip4, IPv6: ip6}).IPs()
}

func addrs(ips ...string) []netip.Addr {
	ret := make([]netip.Addr, 0, len(ips))
	for _, ip := range ips {
		ret = append(ret, netip.MustParseAddr(ip))
	}

	return ret
}

// TestGivenBackAddressesAreNext: the next node has the addresses that were
// given back, and the one after it has the addresses that follow the last ones
// handed out.
func TestGivenBackAddressesAreNext(t *testing.T) {
	alloc := giveBackAllocator(t, "100.64.0.0/10", "fd7a:115c:a1e0::/48", types.IPAllocationStrategySequential)

	first := nextIPs(t, alloc)
	require.Equal(t, addrs("100.64.0.1", "fd7a:115c:a1e0::1"), first)
	second := nextIPs(t, alloc)
	require.Equal(t, addrs("100.64.0.2", "fd7a:115c:a1e0::2"), second)
	require.Equal(t, addrs("100.64.0.3", "fd7a:115c:a1e0::3"), nextIPs(t, alloc))

	alloc.GiveBack(second)
	alloc.GiveBack(first)

	require.Equal(t, second, nextIPs(t, alloc))
	require.Equal(t, first, nextIPs(t, alloc))
	require.Equal(t, addrs("100.64.0.4", "fd7a:115c:a1e0::4"), nextIPs(t, alloc))
}

// TestGivenBackAddressIsForABackfill: an address that was given back is for a
// node that has none of its family as well.
func TestGivenBackAddressIsForABackfill(t *testing.T) {
	alloc := giveBackAllocator(t, "100.64.0.0/10", "fd7a:115c:a1e0::/48", types.IPAllocationStrategySequential)

	first := nextIPs(t, alloc)
	nextIPs(t, alloc)
	alloc.GiveBack(first)

	ip6, err := alloc.allocateNext6()
	require.NoError(t, err)
	require.Equal(t, first[1], *ip6)

	ip4, err := alloc.allocateNext4()
	require.NoError(t, err)
	require.Equal(t, first[0], *ip4)

	require.Equal(t, addrs("100.64.0.3", "fd7a:115c:a1e0::3"), nextIPs(t, alloc))
}

// TestAddressGivenBackTwiceIsGivenOnce: it is one address, for one node.
func TestAddressGivenBackTwiceIsGivenOnce(t *testing.T) {
	alloc := giveBackAllocator(t, "100.64.0.0/10", "", types.IPAllocationStrategySequential)

	first := nextIPs(t, alloc)
	alloc.GiveBack(first)
	alloc.GiveBack(first)

	require.Equal(t, first, nextIPs(t, alloc))
	require.Equal(t, addrs("100.64.0.2"), nextIPs(t, alloc))
}

// TestGivenBackAddressIsUsedOnceTaken: an address that was given back is not
// used, and is used again from when it is handed out, under either strategy.
func TestGivenBackAddressIsUsedOnceTaken(t *testing.T) {
	for _, strategy := range []types.IPAllocationStrategy{
		types.IPAllocationStrategySequential,
		types.IPAllocationStrategyRandom,
	} {
		t.Run(string(strategy), func(t *testing.T) {
			// Two addresses for nodes.
			alloc := giveBackAllocator(t, "100.64.0.0/30", "", strategy)
			nextIPs(t, alloc)
			ips := nextIPs(t, alloc)

			requireUsed := func(want bool) {
				t.Helper()

				used, err := alloc.usedIPs.IPSet()
				require.NoError(t, err)
				require.Equal(t, want, used.Contains(ips[0]))
			}

			requireUsed(true)
			alloc.GiveBack(ips)
			requireUsed(false)
			require.Equal(t, ips, nextIPs(t, alloc))
			requireUsed(true)
		})
	}
}

// TestFreedAddressIsNotNext: the address of a node that was deleted is not the
// next node's, also where an address below it was given back since.
func TestFreedAddressIsNotNext(t *testing.T) {
	alloc := giveBackAllocator(t, "100.64.0.0/10", "", types.IPAllocationStrategySequential)

	undone := nextIPs(t, alloc)
	deleted := nextIPs(t, alloc)

	alloc.FreeIPs(deleted)
	alloc.GiveBack(undone)

	require.Equal(t, undone, nextIPs(t, alloc))
	require.Equal(t, addrs("100.64.0.3"), nextIPs(t, alloc))
}

// TestGivenBackAddressUnderEitherStrategy: an address that was given back is
// there for the next node. The prefix is small, and its other addresses are
// other nodes', so that the random strategy has this one to find.
func TestGivenBackAddressUnderEitherStrategy(t *testing.T) {
	for _, strategy := range []types.IPAllocationStrategy{
		types.IPAllocationStrategySequential,
		types.IPAllocationStrategyRandom,
	} {
		t.Run(string(strategy), func(t *testing.T) {
			alloc := giveBackAllocator(t, "100.64.0.0/29", "", strategy)

			held := make([][]netip.Addr, 0, 6)
			for range cap(held) {
				held = append(held, nextIPs(t, alloc))
			}

			for _, ips := range held {
				alloc.GiveBack(ips)
				require.Equal(t, ips, nextIPs(t, alloc))
			}
		})
	}
}

// TestNoIPv6AddressGivesTheIPv4OneBack: a node that cannot have an address of
// both families has neither.
func TestNoIPv6AddressGivesTheIPv4OneBack(t *testing.T) {
	for _, strategy := range []types.IPAllocationStrategy{
		types.IPAllocationStrategySequential,
		types.IPAllocationStrategyRandom,
	} {
		t.Run(string(strategy), func(t *testing.T) {
			// Two IPv6 addresses for nodes, and six IPv4 ones.
			alloc := giveBackAllocator(t, "100.64.0.0/29", "fd7a:115c:a1e0::/126", strategy)

			held := [][]netip.Addr{nextIPs(t, alloc), nextIPs(t, alloc)}

			for range 10 {
				_, _, err := alloc.Next()
				require.ErrorIs(t, err, ErrCouldNotAllocateIP)
				require.ErrorContains(t, err, "IPv6")
			}

			alloc.GiveBack(held[0])
			require.Len(t, nextIPs(t, alloc), 2)
		})
	}
}

// TestAddressesGivenBackAtOnce: nodes that take addresses together, some of
// which give theirs back, never hold one address between two.
func TestAddressesGivenBackAtOnce(t *testing.T) {
	alloc := giveBackAllocator(t, "100.64.0.0/10", "fd7a:115c:a1e0::/48", types.IPAllocationStrategySequential)

	const (
		workers = 8
		rounds  = 200
	)

	var (
		mu   sync.Mutex
		held = map[netip.Addr]bool{}
		dup  []netip.Addr
		wg   sync.WaitGroup
	)

	for range workers {
		wg.Go(func() {
			for round := range rounds {
				ip4, ip6, err := alloc.Next()
				if err != nil {
					t.Error(err)

					return
				}

				ips := []netip.Addr{*ip4, *ip6}

				mu.Lock()

				for _, ip := range ips {
					if held[ip] {
						dup = append(dup, ip)
					}

					held[ip] = true
				}

				mu.Unlock()

				if round%2 == 0 {
					continue
				}

				mu.Lock()

				for _, ip := range ips {
					delete(held, ip)
				}

				mu.Unlock()

				alloc.GiveBack(ips)
			}
		})
	}

	wg.Wait()

	require.Empty(t, dup, "handed out to two nodes")
	require.Len(t, held, 2*workers*rounds/2)
}
