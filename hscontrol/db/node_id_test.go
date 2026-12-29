package db

import (
	"errors"
	"slices"
	"sync"
	"testing"

	"github.com/juanfont/headscale/hscontrol/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
	"tailscale.com/types/key"
)

var errUndone = errors.New("undone")

// TestReserveNodeID: a reserved id is taken for good, on both databases.
func TestReserveNodeID(t *testing.T) {
	// again opens the same database a second time.
	type database struct {
		db    *HSDatabase
		again func(t *testing.T) *HSDatabase
	}

	databases := map[string]func(t *testing.T) database{
		types.DatabaseSqlite: func(t *testing.T) database {
			t.Helper()

			cfg := &types.Config{
				Database: types.DatabaseConfig{
					Type:   types.DatabaseSqlite,
					Sqlite: types.SqliteConfig{Path: t.TempDir() + "/headscale.db"},
				},
				Policy: types.PolicyConfig{Mode: types.PolicyModeDB},
			}
			open := func(t *testing.T) *HSDatabase {
				t.Helper()

				db, err := NewHeadscaleDatabase(cfg)
				require.NoError(t, err)
				t.Cleanup(func() { _ = db.Close() })

				return db
			}

			return database{open(t), open}
		},
		types.DatabasePostgres: func(t *testing.T) database {
			t.Helper()

			u := newPostgresDBForTest(t)
			open := func(t *testing.T) *HSDatabase {
				t.Helper()

				db := newHeadscaleDBFromPostgresURL(t, u)
				t.Cleanup(func() { _ = db.Close() })

				return db
			}

			return database{open(t), open}
		},
	}

	for name, open := range databases {
		t.Run(name, func(t *testing.T) {
			d := open(t)
			db := d.db
			user := db.CreateUserForTest("reserving-user")

			var last types.NodeID

			// next reserves an id and checks that it is a new one.
			next := func() types.NodeID {
				t.Helper()

				id, err := db.ReserveNodeID()
				require.NoError(t, err)
				require.Greater(t, id, last)

				last = id

				return id
			}

			// insert writes a node under id, or under one of the
			// database's own where id is zero.
			insert := func(id types.NodeID, then error) (types.NodeID, error) {
				node := &types.Node{
					ID:         id,
					MachineKey: key.NewMachine().Public(),
					NodeKey:    key.NewNode().Public(),
					Hostname:   "reserving-node",
					GivenName:  "reserving-node",
					UserID:     &user.ID,
				}

				return Write(db.DB, func(tx *gorm.DB) (types.NodeID, error) {
					err := tx.Create(node).Error
					if err != nil {
						return 0, err
					}

					return node.ID, then
				})
			}

			// The table has held no node.
			require.Equal(t, types.NodeID(1), next())
			require.Equal(t, types.NodeID(2), next())

			// The write of the node it was reserved for is undone.
			undone := next()
			_, err := insert(undone, errUndone)
			require.ErrorIs(t, err, errUndone)
			next()

			// It is kept, and the node is the one that has it.
			kept := next()
			id, err := insert(kept, nil)
			require.NoError(t, err)
			require.Equal(t, kept, id)

			// The database gives an id itself, above those reserved.
			next()

			own, err := insert(0, nil)
			require.NoError(t, err)
			require.Greater(t, own, last)

			last = own

			next()

			// The node with the highest id is deleted.
			highest := next()
			_, err = insert(highest, nil)
			require.NoError(t, err)
			require.NoError(t, db.DeleteNode(&types.Node{ID: highest}))
			next()

			// An id that is in the table is not written over.
			_, err = insert(kept, nil)
			require.Error(t, err)

			// Many at once.
			const at = 20

			ids := make([]types.NodeID, at)

			var wg sync.WaitGroup

			for i := range ids {
				wg.Go(func() {
					var err error

					ids[i], err = db.ReserveNodeID()
					assert.NoError(t, err)
				})
			}

			wg.Wait()
			slices.Sort(ids)
			require.Len(t, slices.Compact(slices.Clone(ids)), at, "each has its own")
			require.Greater(t, ids[0], last)

			last = ids[at-1]

			// The head starts again.
			require.NoError(t, db.Close())

			db = d.again(t)

			next()
		})
	}
}

// TestReserveNodeIDFromTheDefault: a Postgres column that owns no sequence
// takes its ids from its default. One with neither gives none, and says so.
func TestReserveNodeIDFromTheDefault(t *testing.T) {
	db := newPostgresTestDB(t)
	t.Cleanup(func() { _ = db.Close() })

	first, err := db.ReserveNodeID()
	require.NoError(t, err)

	require.NoError(t, db.DB.Exec(`ALTER SEQUENCE nodes_id_seq OWNED BY NONE`).Error)

	second, err := db.ReserveNodeID()
	require.NoError(t, err)
	require.Equal(t, first+1, second)

	// And an insert takes the one after it.
	node := db.CreateNodeForTest(db.CreateUserForTest("default-user"))
	require.Equal(t, second+1, node.ID)

	require.NoError(t, db.DB.Exec(`ALTER TABLE nodes ALTER COLUMN id DROP DEFAULT`).Error)

	_, err = db.ReserveNodeID()
	require.ErrorIs(t, err, errNoNodeID)
}

// TestReserveNodeIDAboveTheTable: SQLite's own count is behind the ids that
// are in the table, or is not there. The id is above them all the same.
func TestReserveNodeIDAboveTheTable(t *testing.T) {
	for name, change := range map[string]string{
		"behind":    `UPDATE sqlite_sequence SET seq = 1 WHERE name = 'nodes'`,
		"not there": `DELETE FROM sqlite_sequence WHERE name = 'nodes'`,
	} {
		t.Run(name, func(t *testing.T) {
			db, err := newSQLiteTestDB()
			require.NoError(t, err)
			t.Cleanup(func() { _ = db.Close() })

			nodes := db.CreateNodesForTest(db.CreateUserForTest("counted-user"), 5)
			require.NoError(t, db.DB.Exec(change).Error)

			id, err := db.ReserveNodeID()
			require.NoError(t, err)
			require.Equal(t, nodes[4].ID+1, id)
		})
	}
}
