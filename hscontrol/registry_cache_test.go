package hscontrol

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/juanfont/headscale/hscontrol/mapper"
	"github.com/juanfont/headscale/hscontrol/registry"
	"github.com/juanfont/headscale/hscontrol/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func cachedWorld(headNodeID string) *registry.World {
	return &registry.World{
		RendererVersion: registry.RendererVersion1,
		Revision:        7,
		HeadNodeID:      headNodeID,
		Addresses:       []string{"fd7a:115c:a1e0:1::a"},
	}
}

// The whole point of the file: what a head knew before it stopped is what it
// knows when it starts, cursor and documents together.
func TestRegistryCacheRoundTrip(t *testing.T) {
	path := filepath.Join(t.TempDir(), "registry-cache.json")
	cursor := int64(42)

	require.NoError(t, saveRegistryCache(path, registryCache{
		Cursor: &cursor,
		Worlds: map[string]*registry.World{"3": cachedWorld("3")},
	}))

	loaded, err := loadRegistryCache(path)
	require.NoError(t, err)
	require.NotNil(t, loaded.Cursor)
	assert.Equal(t, int64(42), *loaded.Cursor)
	assert.Equal(t, cachedWorld("3"), loaded.Worlds["3"])

	assert.Equal(t, map[types.NodeID]*registry.World{types.NodeID(3): cachedWorld("3")},
		loaded.worldsByNodeID())
}

func TestRegistryCacheRoundTripV2World(t *testing.T) {
	path := filepath.Join(t.TempDir(), "registry-cache-v2.json")
	cursor := int64(99)
	w := &registry.World{
		RendererVersion: registry.RendererVersion2,
		Revision:        12,
		HeadNodeID:      "4",
		Addresses:       []string{"fd7a:115c:a1e0:1::b"},
		Filters: []registry.Filter{
			{
				Src:        "fd7a:115c:a1e0:1::b/128",
				Dst:        "fd7a:115c:a1e0:1::1/128",
				PortRanges: []registry.PortRange{{80, 80}, {8000, 8100}},
				Protos:     []int{6},
			},
		},
	}

	require.NoError(t, saveRegistryCache(path, registryCache{
		Cursor: &cursor,
		Worlds: map[string]*registry.World{"4": w},
	}))

	loaded, err := loadRegistryCache(path)
	require.NoError(t, err)
	assert.Equal(t, w, loaded.Worlds["4"])
}

// A cursor of zero and no cursor at all are different requests — the client
// takes a POINTER for exactly that reason — so the file has to be able to say
// both.
func TestRegistryCacheDistinguishesNoCursorFromZero(t *testing.T) {
	dir := t.TempDir()

	zero := int64(0)
	require.NoError(t, saveRegistryCache(filepath.Join(dir, "zero.json"), registryCache{Cursor: &zero}))
	require.NoError(t, saveRegistryCache(filepath.Join(dir, "none.json"), registryCache{}))

	loadedZero, err := loadRegistryCache(filepath.Join(dir, "zero.json"))
	require.NoError(t, err)
	require.NotNil(t, loadedZero.Cursor)
	assert.Equal(t, int64(0), *loadedZero.Cursor)

	loadedNone, err := loadRegistryCache(filepath.Join(dir, "none.json"))
	require.NoError(t, err)
	assert.Nil(t, loadedNone.Cursor)
}

// A head that has never run has no file, and that is not a fault: it starts
// cold, asks for the tail, and caches what it fetches on demand.
func TestRegistryCacheIsEmptyWhenAbsent(t *testing.T) {
	loaded, err := loadRegistryCache(filepath.Join(t.TempDir(), "absent.json"))
	require.NoError(t, err)
	assert.Nil(t, loaded.Cursor)
	assert.Empty(t, loaded.Worlds)
}

// Temp file plus rename, so a head killed mid-write comes back to the whole of
// the last cache rather than half of this one — and leaves no debris behind.
func TestRegistryCacheWritesAtomically(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "registry-cache.json")

	first := int64(1)
	require.NoError(t, saveRegistryCache(path, registryCache{Cursor: &first}))

	second := int64(2)
	require.NoError(t, saveRegistryCache(path, registryCache{Cursor: &second}))

	entries, err := os.ReadDir(dir)
	require.NoError(t, err)
	require.Len(t, entries, 1, "no temp file may be left behind")
	assert.Equal(t, "registry-cache.json", entries[0].Name())

	loaded, err := loadRegistryCache(path)
	require.NoError(t, err)
	require.NotNil(t, loaded.Cursor)
	assert.Equal(t, int64(2), *loaded.Cursor)
}

// The directory is made rather than demanded: a fresh volume mounted at the
// state directory is the ordinary first boot.
func TestRegistryCacheCreatesItsDirectory(t *testing.T) {
	path := filepath.Join(t.TempDir(), "state", "registry-cache.json")

	require.NoError(t, saveRegistryCache(path, registryCache{}))
	assert.FileExists(t, path)
}

// A file that will not parse is reported rather than swallowed here; what the
// head DOES about it is the runner's decision, not the loader's.
func TestRegistryCacheReportsUnreadableContents(t *testing.T) {
	path := filepath.Join(t.TempDir(), "registry-cache.json")
	require.NoError(t, os.WriteFile(path, []byte("{not json"), 0o600))

	_, err := loadRegistryCache(path)
	require.Error(t, err)
}

// The worlds a mapper hands back are keyed by node id and the file's are
// keyed by the decimal id the channel names a node by, so the conversion has
// to survive the trip in both directions.
func TestRegistryCacheKeysAreHeadNodeIDs(t *testing.T) {
	cache := registryCacheOf(
		map[types.NodeID]*registry.World{types.NodeID(3): cachedWorld("3")},
		mapper.WorldMarks{Changed: map[types.NodeID]int64{types.NodeID(3): 8}},
		nil,
	)

	blob, err := json.Marshal(cache)
	require.NoError(t, err)
	assert.Contains(t, string(blob), `"3":`)
	assert.Contains(t, string(blob), `"changed":{"3":8}`)

	assert.Equal(t, map[types.NodeID]*registry.World{types.NodeID(3): cachedWorld("3")},
		cache.worldsByNodeID())
	assert.Equal(t, map[types.NodeID]int64{types.NodeID(3): 8}, cache.changedByNodeID())
}

// The file is read by the head that wrote it and by the one before it. A file
// from before this field has no `changed`, and loads as nothing named; a file
// with it loads in a head that does not know the field, which ignores it and
// keeps the cursor and every World. Both read every World again before serving
// it, so neither needs more.
//
// `closed` is the same: absent from an older file, which loads as nothing
// closed, and ignored by an older head.
func TestRegistryCacheIsReadAcrossTheChangedField(t *testing.T) {
	path := filepath.Join(t.TempDir(), "cache.json")

	// What the head before this one wrote: an event forgot the node's World.
	before := `{"cursor":41,"sweep_owed":false,"worlds":{"3":{"renderer_version":1,"revision":7,"head_node_id":"3"}}}`
	require.NoError(t, os.WriteFile(path, []byte(before), 0o600))

	loaded, err := loadRegistryCache(path)
	require.NoError(t, err)
	require.NotNil(t, loaded.Cursor)
	assert.Equal(t, int64(41), *loaded.Cursor)
	assert.Len(t, loaded.worldsByNodeID(), 1)
	assert.Empty(t, loaded.changedByNodeID())
	assert.Empty(t, loaded.marks().Closed)
	assert.Empty(t, loaded.marks().Refused)

	// What this head writes, read as the head before it reads a cache: the
	// same three fields, and nothing else.
	cursor := int64(42)
	last := time.Date(2026, 12, 29, 1, 2, 3, 0, time.UTC)
	written := mapper.WorldMarks{
		Changed: map[types.NodeID]int64{4: 9, 5: 2, 6: 0},
		Refused: map[types.NodeID]mapper.WorldRefusal{
			4: {Counted: 31500 * time.Millisecond, Last: last},
			5: {Counted: 20 * time.Second},
			6: {Last: last.Add(time.Second)},
		},
		Closed:   []types.NodeID{4},
		Refusing: last.Add(2 * time.Second),
		At:       last.Add(3 * time.Second),
	}
	require.NoError(t, saveRegistryCache(path, registryCacheOf(
		map[types.NodeID]*registry.World{3: cachedWorld("3"), 4: cachedWorld("4"), 5: cachedWorld("5")},
		written,
		&cursor,
	)))

	loaded, err = loadRegistryCache(path)
	require.NoError(t, err)
	assert.Equal(t, written, loaded.marks())

	blob, err := os.ReadFile(path)
	require.NoError(t, err)

	var older struct {
		Cursor    *int64                     `json:"cursor"`
		SweepOwed bool                       `json:"sweep_owed"`
		Worlds    map[string]*registry.World `json:"worlds"`
	}
	require.NoError(t, json.Unmarshal(blob, &older))
	require.NotNil(t, older.Cursor)
	assert.Equal(t, int64(42), *older.Cursor)
	assert.Equal(t,
		map[string]*registry.World{"3": cachedWorld("3"), "4": cachedWorld("4"), "5": cachedWorld("5")},
		older.Worlds, "the changed node's last World is still in the file for it")

	// And as the head that knew `changed` and neither of the others reads it.
	var between struct {
		Cursor  *int64           `json:"cursor"`
		Changed map[string]int64 `json:"changed"`
	}
	require.NoError(t, json.Unmarshal(blob, &between))
	assert.Equal(t, map[string]int64{"4": 9, "5": 2, "6": 0}, between.Changed)

	// The file says what was counted in whole milliseconds and the times in
	// UTC, under these names.
	var spelled map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(blob, &spelled))
	assert.JSONEq(t, `{"4":{"counted_ms":31500,"last":"2026-12-29T01:02:03Z"},`+
		`"5":{"counted_ms":20000},"6":{"counted_ms":0,"last":"2026-12-29T01:02:04Z"}}`,
		string(spelled["refused"]))
	assert.JSONEq(t, `"2026-12-29T01:02:05Z"`, string(spelled["refused_last"]))
	assert.JSONEq(t, `"2026-12-29T01:02:06Z"`, string(spelled["refused_as_of"]))
	assert.JSONEq(t, `["4"]`, string(spelled["closed"]))

	// The head's own last refused read is written with when it was taken
	// even when no node has anything counted yet.
	require.NoError(t, saveRegistryCache(path, registryCacheOf(nil, mapper.WorldMarks{
		Changed:  map[types.NodeID]int64{4: 9},
		Refused:  map[types.NodeID]mapper.WorldRefusal{},
		Refusing: last,
		At:       last.Add(time.Second),
	}, &cursor)))

	loaded, err = loadRegistryCache(path)
	require.NoError(t, err)
	assert.Equal(t, last, loaded.marks().Refusing)
	assert.Equal(t, last.Add(time.Second), loaded.marks().At)

	// And so is what is counted against a node when the head's own last
	// refused read is not.
	require.NoError(t, saveRegistryCache(path, registryCacheOf(nil, mapper.WorldMarks{
		Changed: map[types.NodeID]int64{4: 9},
		Refused: map[types.NodeID]mapper.WorldRefusal{4: {Counted: time.Second, Last: last}},
		At:      last.Add(time.Second),
	}, &cursor)))

	loaded, err = loadRegistryCache(path)
	require.NoError(t, err)
	assert.True(t, loaded.marks().Refusing.IsZero())
	assert.Equal(t, last.Add(time.Second), loaded.marks().At)

	// A file with nothing named, refused or closed carries none of the
	// fields at all.
	require.NoError(t, saveRegistryCache(path, registryCacheOf(nil, mapper.WorldMarks{}, &cursor)))

	blob, err = os.ReadFile(path)
	require.NoError(t, err)
	assert.NotContains(t, string(blob), "changed")
	assert.NotContains(t, string(blob), "refused")
	assert.NotContains(t, string(blob), "closed")

	// An id that is not one is dropped, and the rest are kept.
	marks := registryCache{
		Closed: []string{"four", "4"},
		Refused: map[string]cachedRefusal{
			"five": {CountedMS: 1000, Last: last},
			"5":    {CountedMS: 2000, Last: last},
		},
	}.marks()
	assert.Equal(t, []types.NodeID{4}, marks.Closed)
	assert.Equal(t, map[types.NodeID]mapper.WorldRefusal{5: {Counted: 2 * time.Second, Last: last}}, marks.Refused)
}

// An id the file carries that is not a head node id is dropped rather than
// guessed at: the cache is a convenience, and a document that cannot be
// attributed to a node is one the head is better off fetching again.
func TestRegistryCacheDropsAnUnreadableKey(t *testing.T) {
	cache := registryCache{Worlds: map[string]*registry.World{"three": cachedWorld("three")}}

	assert.Empty(t, cache.worldsByNodeID())
}

// writeUnreadable puts something at the cache path that is not a cache.
func writeUnreadable(path string) error {
	return os.WriteFile(path, []byte("{not json"), 0o600)
}
