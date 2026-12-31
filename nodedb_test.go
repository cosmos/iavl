package iavl

import (
	"errors"
	"fmt"
	"math/rand"
	"runtime"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	gomock "go.uber.org/mock/gomock"

	dbm "github.com/cosmos/iavl/db"
	"github.com/cosmos/iavl/mock"
)

func BenchmarkNodeKey(b *testing.B) {
	ndb := &nodeDB{}

	for i := 0; i < b.N; i++ {
		nk := &NodeKey{
			version: int64(i),
			nonce:   uint32(i), //nolint: gosec // used in testing
		}
		ndb.nodeKey(nk.GetKey())
	}
}

func BenchmarkTreeString(b *testing.B) {
	tree := makeAndPopulateMutableTree(b)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		sink, _ = tree.String()
		require.NotNil(b, sink)
	}

	if sink == nil {
		b.Fatal("Benchmark did not run")
	}
	sink = (interface{})(nil)
}

func TestNewNoDbStorage_StorageVersionInDb_Success(t *testing.T) {
	const expectedVersion = defaultStorageVersionValue

	ctrl := gomock.NewController(t)
	dbMock := mock.NewMockDB(ctrl)

	dbMock.EXPECT().Get(gomock.Any()).Return([]byte(expectedVersion), nil).Times(1)
	dbMock.EXPECT().NewBatchWithSize(gomock.Any()).Return(nil).Times(1)

	ndb := newNodeDB(dbMock, 0, DefaultOptions(), NewNopLogger())
	require.Equal(t, expectedVersion, ndb.storageVersion)
}

func TestNewNoDbStorage_ErrorInConstructor_DefaultSet(t *testing.T) {
	const expectedVersion = defaultStorageVersionValue

	ctrl := gomock.NewController(t)
	dbMock := mock.NewMockDB(ctrl)

	dbMock.EXPECT().Get(gomock.Any()).Return(nil, errors.New("some db error")).Times(1)
	dbMock.EXPECT().NewBatchWithSize(gomock.Any()).Return(nil).Times(1)
	ndb := newNodeDB(dbMock, 0, DefaultOptions(), NewNopLogger())
	require.Equal(t, expectedVersion, ndb.getStorageVersion())
}

func TestNewNoDbStorage_DoesNotExist_DefaultSet(t *testing.T) {
	const expectedVersion = defaultStorageVersionValue

	ctrl := gomock.NewController(t)
	dbMock := mock.NewMockDB(ctrl)

	dbMock.EXPECT().Get(gomock.Any()).Return(nil, nil).Times(1)
	dbMock.EXPECT().NewBatchWithSize(gomock.Any()).Return(nil).Times(1)

	ndb := newNodeDB(dbMock, 0, DefaultOptions(), NewNopLogger())
	require.Equal(t, expectedVersion, ndb.getStorageVersion())
}

func TestSetStorageVersion_Success(t *testing.T) {
	const expectedVersion = fastStorageVersionValue

	db := dbm.NewMemDB()

	ndb := newNodeDB(db, 0, DefaultOptions(), NewNopLogger())
	require.Equal(t, defaultStorageVersionValue, ndb.getStorageVersion())

	_, latestVersion, err := ndb.getLatestVersion()
	require.NoError(t, err)

	err = ndb.SetFastStorageVersionToBatch(latestVersion)
	require.NoError(t, err)

	require.Equal(t, expectedVersion+fastStorageVersionDelimiter+strconv.Itoa(int(latestVersion)), ndb.getStorageVersion())
	require.NoError(t, ndb.batch.Write())
}

func TestSetStorageVersion_DBFailure_OldKept(t *testing.T) {
	ctrl := gomock.NewController(t)
	dbMock := mock.NewMockDB(ctrl)
	batchMock := mock.NewMockBatch(ctrl)

	expectedErrorMsg := "some db error"

	expectedFastCacheVersion := 2

	dbMock.EXPECT().Get(gomock.Any()).Return([]byte(defaultStorageVersionValue), nil).Times(1)
	dbMock.EXPECT().NewBatchWithSize(gomock.Any()).Return(batchMock).Times(1)

	batchMock.EXPECT().GetByteSize().Return(100, nil).Times(1)
	batchMock.EXPECT().Set(metadataKeyFormat.Key([]byte(storageVersionKey)), []byte(fastStorageVersionValue+fastStorageVersionDelimiter+strconv.Itoa(expectedFastCacheVersion))).Return(errors.New(expectedErrorMsg)).Times(1)

	ndb := newNodeDB(dbMock, 0, DefaultOptions(), NewNopLogger())
	require.Equal(t, defaultStorageVersionValue, ndb.getStorageVersion())

	err := ndb.SetFastStorageVersionToBatch(int64(expectedFastCacheVersion))
	require.Error(t, err)
	require.Equal(t, expectedErrorMsg, err.Error())
	require.Equal(t, defaultStorageVersionValue, ndb.getStorageVersion())
}

func TestSetStorageVersion_InvalidVersionFailure_OldKept(t *testing.T) {
	ctrl := gomock.NewController(t)
	dbMock := mock.NewMockDB(ctrl)
	batchMock := mock.NewMockBatch(ctrl)

	expectedErrorMsg := errInvalidFastStorageVersion

	invalidStorageVersion := fastStorageVersionValue + fastStorageVersionDelimiter + "1" + fastStorageVersionDelimiter + "2"

	dbMock.EXPECT().Get(gomock.Any()).Return([]byte(invalidStorageVersion), nil).Times(1)
	dbMock.EXPECT().NewBatchWithSize(gomock.Any()).Return(batchMock).Times(1)

	ndb := newNodeDB(dbMock, 0, DefaultOptions(), NewNopLogger())
	require.Equal(t, invalidStorageVersion, ndb.getStorageVersion())

	err := ndb.SetFastStorageVersionToBatch(0)
	require.Error(t, err)
	require.Equal(t, expectedErrorMsg, err)
	require.Equal(t, invalidStorageVersion, ndb.getStorageVersion())
}

func TestSetStorageVersion_FastVersionFirst_VersionAppended(t *testing.T) {
	db := dbm.NewMemDB()
	ndb := newNodeDB(db, 0, DefaultOptions(), NewNopLogger())
	ndb.storageVersion = fastStorageVersionValue
	ndb.latestVersion = 100

	err := ndb.SetFastStorageVersionToBatch(ndb.latestVersion)
	require.NoError(t, err)
	require.Equal(t, fastStorageVersionValue+fastStorageVersionDelimiter+strconv.Itoa(int(ndb.latestVersion)), ndb.storageVersion)
}

func TestSetStorageVersion_FastVersionSecond_VersionAppended(t *testing.T) {
	db := dbm.NewMemDB()
	ndb := newNodeDB(db, 0, DefaultOptions(), NewNopLogger())
	ndb.latestVersion = 100

	storageVersionBytes := []byte(fastStorageVersionValue)
	storageVersionBytes[len(fastStorageVersionValue)-1]++ // increment last byte
	ndb.storageVersion = string(storageVersionBytes)

	err := ndb.SetFastStorageVersionToBatch(ndb.latestVersion)
	require.NoError(t, err)
	require.Equal(t, string(storageVersionBytes)+fastStorageVersionDelimiter+strconv.Itoa(int(ndb.latestVersion)), ndb.storageVersion)
}

func TestSetStorageVersion_SameVersionTwice(t *testing.T) {
	db := dbm.NewMemDB()
	ndb := newNodeDB(db, 0, DefaultOptions(), NewNopLogger())
	ndb.latestVersion = 100

	storageVersionBytes := []byte(fastStorageVersionValue)
	storageVersionBytes[len(fastStorageVersionValue)-1]++ // increment last byte
	ndb.storageVersion = string(storageVersionBytes)

	err := ndb.SetFastStorageVersionToBatch(ndb.latestVersion)
	require.NoError(t, err)
	newStorageVersion := string(storageVersionBytes) + fastStorageVersionDelimiter + strconv.Itoa(int(ndb.latestVersion))
	require.Equal(t, newStorageVersion, ndb.storageVersion)

	err = ndb.SetFastStorageVersionToBatch(ndb.latestVersion)
	require.NoError(t, err)
	require.Equal(t, newStorageVersion, ndb.storageVersion)
}

// Test case where version is incorrect and has some extra garbage at the end
func TestShouldForceFastStorageUpdate_DefaultVersion_True(t *testing.T) {
	db := dbm.NewMemDB()
	ndb := newNodeDB(db, 0, DefaultOptions(), NewNopLogger())
	ndb.storageVersion = defaultStorageVersionValue
	ndb.latestVersion = 100

	shouldForce, err := ndb.shouldForceFastStorageUpgrade()
	require.False(t, shouldForce)
	require.NoError(t, err)
}

func TestShouldForceFastStorageUpdate_FastVersion_Greater_True(t *testing.T) {
	db := dbm.NewMemDB()
	ndb := newNodeDB(db, 0, DefaultOptions(), NewNopLogger())
	ndb.latestVersion = 100
	ndb.storageVersion = fastStorageVersionValue + fastStorageVersionDelimiter + strconv.Itoa(int(ndb.latestVersion+1))

	shouldForce, err := ndb.shouldForceFastStorageUpgrade()
	require.True(t, shouldForce)
	require.NoError(t, err)
}

func TestShouldForceFastStorageUpdate_FastVersion_Smaller_True(t *testing.T) {
	db := dbm.NewMemDB()
	ndb := newNodeDB(db, 0, DefaultOptions(), NewNopLogger())
	ndb.latestVersion = 100
	ndb.storageVersion = fastStorageVersionValue + fastStorageVersionDelimiter + strconv.Itoa(int(ndb.latestVersion-1))

	shouldForce, err := ndb.shouldForceFastStorageUpgrade()
	require.True(t, shouldForce)
	require.NoError(t, err)
}

func TestShouldForceFastStorageUpdate_FastVersion_Match_False(t *testing.T) {
	db := dbm.NewMemDB()
	ndb := newNodeDB(db, 0, DefaultOptions(), NewNopLogger())
	ndb.latestVersion = 100
	ndb.storageVersion = fastStorageVersionValue + fastStorageVersionDelimiter + strconv.Itoa(int(ndb.latestVersion))

	shouldForce, err := ndb.shouldForceFastStorageUpgrade()
	require.False(t, shouldForce)
	require.NoError(t, err)
}

func TestIsFastStorageEnabled_True(t *testing.T) {
	db := dbm.NewMemDB()
	ndb := newNodeDB(db, 0, DefaultOptions(), NewNopLogger())
	ndb.latestVersion = 100
	ndb.storageVersion = fastStorageVersionValue + fastStorageVersionDelimiter + strconv.Itoa(int(ndb.latestVersion))

	require.True(t, ndb.hasUpgradedToFastStorage())
}

func TestIsFastStorageEnabled_False(t *testing.T) {
	db := dbm.NewMemDB()
	ndb := newNodeDB(db, 0, DefaultOptions(), NewNopLogger())
	ndb.latestVersion = 100
	ndb.storageVersion = defaultStorageVersionValue

	shouldForce, err := ndb.shouldForceFastStorageUpgrade()
	require.False(t, shouldForce)
	require.NoError(t, err)
}

func TestTraverseNodes(t *testing.T) {
	tree := getTestTree(0)
	// version 1
	for i := 0; i < 20; i++ {
		_, err := tree.Set([]byte{byte(i)}, []byte{byte(i)})
		require.NoError(t, err)
	}
	_, _, err := tree.SaveVersion()
	require.NoError(t, err)
	// version 2, no commit
	_, _, err = tree.SaveVersion()
	require.NoError(t, err)
	// version 3
	for i := 20; i < 30; i++ {
		_, err := tree.Set([]byte{byte(i)}, []byte{byte(i)})
		require.NoError(t, err)
	}
	_, _, err = tree.SaveVersion()
	require.NoError(t, err)

	count := 0
	err = tree.ndb.traverseNodes(func(node *Node) error {
		actualNode, err := tree.ndb.GetNode(node.GetKey())
		if err != nil {
			return err
		}
		if actualNode.String() != node.String() {
			return errors.New("found unexpected node")
		}
		count++
		return nil
	})
	require.NoError(t, err)
	require.Equal(t, 64, count)
}

func assertOrphansAndBranches(t *testing.T, ndb *nodeDB, version int64, branches int, orphanKeys [][]byte) {
	var branchCount, orphanIndex int
	err := ndb.traverseOrphans(version, version+1, func(node *Node) error {
		if node.isLeaf() {
			require.Equal(t, orphanKeys[orphanIndex], node.key)
			orphanIndex++
		} else {
			branchCount++
		}
		return nil
	})

	require.NoError(t, err)
	require.Equal(t, branches, branchCount)
}

func TestNodeDB_traverseOrphans(t *testing.T) {
	tree := getTestTree(0)
	var up bool
	var err error

	// version 1
	for i := 0; i < 20; i++ {
		up, err = tree.Set([]byte{byte(i)}, []byte{byte(i)})
		require.False(t, up)
		require.NoError(t, err)
	}
	_, _, err = tree.SaveVersion()
	require.NoError(t, err)
	// note: assertions were constructed by hand after inspecting the output of the graphviz below.
	// WriteDOTGraphToFile("/tmp/tree_one.dot", tree.ImmutableTree)

	// version 2
	up, err = tree.Set([]byte{byte(19)}, []byte{byte(0)})
	require.True(t, up)
	require.NoError(t, err)
	_, _, err = tree.SaveVersion()
	require.NoError(t, err)
	// WriteDOTGraphToFile("/tmp/tree_two.dot", tree.ImmutableTree)

	assertOrphansAndBranches(t, tree.ndb, 1, 5, [][]byte{{byte(19)}})

	// version 3
	k, up, err := tree.Remove([]byte{byte(0)})
	require.Equal(t, []byte{byte(0)}, k)
	require.True(t, up)
	require.NoError(t, err)

	_, _, err = tree.SaveVersion()
	require.NoError(t, err)
	// WriteDOTGraphToFile("/tmp/tree_three.dot", tree.ImmutableTree)

	assertOrphansAndBranches(t, tree.ndb, 2, 4, [][]byte{{byte(0)}})

	// version 4
	k, up, err = tree.Remove([]byte{byte(1)})
	require.Equal(t, []byte{byte(1)}, k)
	require.True(t, up)
	require.NoError(t, err)
	k, up, err = tree.Remove([]byte{byte(19)})
	require.Equal(t, []byte{byte(0)}, k)
	require.True(t, up)
	require.NoError(t, err)

	_, _, err = tree.SaveVersion()
	require.NoError(t, err)
	// WriteDOTGraphToFile("/tmp/tree_four.dot", tree.ImmutableTree)

	assertOrphansAndBranches(t, tree.ndb, 3, 7, [][]byte{{byte(1)}, {byte(19)}})

	// version 5
	k, up, err = tree.Remove([]byte{byte(10)})
	require.Equal(t, []byte{byte(10)}, k)
	require.True(t, up)
	require.NoError(t, err)
	k, up, err = tree.Remove([]byte{byte(9)})
	require.Equal(t, []byte{byte(9)}, k)
	require.True(t, up)
	require.NoError(t, err)
	up, err = tree.Set([]byte{byte(12)}, []byte{byte(0)})
	require.True(t, up)
	require.NoError(t, err)

	_, _, err = tree.SaveVersion()
	require.NoError(t, err)
	// WriteDOTGraphToFile("/tmp/tree_five.dot", tree.ImmutableTree)

	assertOrphansAndBranches(t, tree.ndb, 4, 8, [][]byte{{byte(9)}, {byte(10)}, {byte(12)}})
}

func makeAndPopulateMutableTree(tb testing.TB) *MutableTree {
	memDB := dbm.NewMemDB()
	tree := NewMutableTree(memDB, 0, false, NewNopLogger(), InitialVersionOption(9))

	for i := 0; i < 1e4; i++ {
		buf := make([]byte, 0, (i/255)+1)
		for j := 0; 1<<j <= i; j++ {
			buf = append(buf, byte((i>>j)&0xff))
		}
		tree.Set(buf, buf) //nolint:errcheck
	}
	_, _, err := tree.SaveVersion()
	require.Nil(tb, err, "Expected .SaveVersion to succeed")
	return tree
}

func TestDeleteVersionsFromNoDeadlock(t *testing.T) {
	const expectedVersion = fastStorageVersionValue

	db := dbm.NewMemDB()

	ndb := newNodeDB(db, 0, DefaultOptions(), NewNopLogger())
	require.Equal(t, defaultStorageVersionValue, ndb.getStorageVersion())

	err := ndb.SetFastStorageVersionToBatch(ndb.latestVersion)
	require.NoError(t, err)

	_, latestVersion, err := ndb.getLatestVersion()
	require.NoError(t, err)
	require.Equal(t, expectedVersion+fastStorageVersionDelimiter+strconv.Itoa(int(latestVersion)), ndb.getStorageVersion())
	require.NoError(t, ndb.batch.Write())

	// Reported in https://github.com/cosmos/iavl/issues/842
	// there was a deadlock that triggered on an invalid version being
	// checked for deletion.
	// Now add in data to trigger the error path.
	ndb.versionReaders[latestVersion+1] = 2

	errCh := make(chan error)
	targetVersion := latestVersion - 1

	go func() {
		defer close(errCh)
		errCh <- ndb.DeleteVersionsFrom(targetVersion)
	}()

	select {
	case err = <-errCh:
		// Happy path, the mutex was unlocked fast enough.

	case <-time.After(2 * time.Second):
		t.Error("code did not return even after 2 seconds")
	}

	require.True(t, ndb.mtx.TryLock(), "tryLock failed mutex was still locked")
	ndb.mtx.Unlock() // Since TryLock passed, the lock is now solely being held by us.
	require.Error(t, err, "")
	require.Contains(t, err.Error(), fmt.Sprintf("unable to delete version %v with 2 active readers", targetVersion+2))
}

func TestCloseNodeDB(t *testing.T) {
	db := dbm.NewMemDB()
	defer db.Close()
	opts := DefaultOptions()
	opts.AsyncPruning = true
	ndb := newNodeDB(db, 0, opts, NewNopLogger())
	require.NoError(t, ndb.Close())
	require.NoError(t, ndb.Close()) // must not block or fail on second call
}

func TestUnsetCommittingIdempotent(t *testing.T) {
	// A case is a sequence of calls on a fresh nodeDB: "set" is SetCommitting,
	// "unset" is UnsetCommitting. Reported in https://github.com/cosmos/iavl/issues/953:
	// the old code pushed into a channel with room for one signal, so any extra
	// unset found the seat taken and waited for a commit that was never going to end.
	tests := map[string][]string{
		"unset without a commit":       {"unset"},
		"unset twice without a commit": {"unset", "unset"},
		"unset after a commit":         {"set", "unset"},
		"extra unset after a commit":   {"set", "unset", "unset"},
		"two commits, one unset":       {"set", "set", "unset"},
		"unset between two commits":    {"set", "unset", "set", "unset"},
	}

	for name, calls := range tests {
		t.Run(name, func(t *testing.T) {
			db := dbm.NewMemDB()
			defer db.Close()
			ndb := newNodeDB(db, 0, DefaultOptions(), NewNopLogger())

			done := make(chan struct{})
			go func() {
				defer close(done)
				for _, call := range calls {
					switch call {
					case "set":
						ndb.SetCommitting()
					case "unset":
						ndb.UnsetCommitting()
					default:
						t.Errorf("unknown call %q", call)
					}
				}
			}()

			select {
			case <-done:
			case <-time.After(2 * time.Second):
				t.Fatalf("%v did not finish: UnsetCommitting blocked instead of returning", calls)
			}

			require.False(t, ndb.IsCommitting(), "%v ends unset, so the tree must not look committing", calls)
		})
	}
}

func TestUnsetCommittingSignalsPruning(t *testing.T) {
	// The pruning goroutine parks on chCommitting while a commit is in progress.
	// Idempotent unset is only correct if the first signal still gets through.
	db := dbm.NewMemDB()
	defer db.Close()
	ndb := newNodeDB(db, 0, DefaultOptions(), NewNopLogger())

	ndb.SetCommitting()
	ndb.UnsetCommitting()

	select {
	case <-ndb.chCommitting:
	default:
		t.Fatal("commit-finished signal was dropped; pruning would wait forever")
	}
}

func TestGetFirstNonLegacyVersion(t *testing.T) {
	db := dbm.NewMemDB()
	ndb := newNodeDB(db, 0, DefaultOptions(), NewNopLogger())

	// Test case 1: Empty database
	firstVersion, err := ndb.getFirstNonLegacyVersion()
	require.NoError(t, err)
	require.Equal(t, int64(0), firstVersion)

	// Test case 2: Database with only legacy versions
	// Create a legacy version at version 1
	legacyRoot := GetRootKey(1)
	require.NoError(t, ndb.batch.Set(ndb.legacyRootKey(1), legacyRoot))
	require.NoError(t, ndb.batch.Write())

	firstVersion, err = ndb.getFirstNonLegacyVersion()
	require.NoError(t, err)
	require.Equal(t, int64(0), firstVersion)

	// Test case 3: Database with both legacy and non-legacy versions
	// Create a non-legacy version at version 2
	nonLegacyRoot := GetRootKey(2)
	require.NoError(t, ndb.batch.Set(ndb.nodeKey(nonLegacyRoot), []byte{}))
	require.NoError(t, ndb.batch.Write())

	firstVersion, err = ndb.getFirstNonLegacyVersion()
	require.NoError(t, err)
	require.Equal(t, int64(2), firstVersion)

	// Test case 4: Database with multiple non-legacy versions
	// Create another non-legacy version at version 3
	nonLegacyRoot3 := GetRootKey(3)
	require.NoError(t, ndb.batch.Set(ndb.nodeKey(nonLegacyRoot3), []byte{}))
	require.NoError(t, ndb.batch.Write())

	firstVersion, err = ndb.getFirstNonLegacyVersion()
	require.NoError(t, err)
	require.Equal(t, int64(2), firstVersion) // Should still return the first non-legacy version
}

// TestNodeDB_ReadAfterFastNodeDelete is a regression test for a race condition
// when a delete operation followed by a concurrent read repopulates the cache
// with the old DB value.
func TestNodeDB_ReadAfterFastNodeDelete(t *testing.T) {
	attempts := 10_000
	for i := 0; i < attempts; i++ {
		tree := NewMutableTree(dbm.NewMemDB(), 0, false, NewNopLogger())

		key := []byte("alice-balance")
		_, err := tree.Set(key, []byte("100"))
		require.NoError(t, err)
		// a second key to keep tree root non-nil after removing the target
		_, err = tree.Set([]byte("bob-balance"), []byte("200"))
		require.NoError(t, err)

		// save version and snapshot
		_, version, err := tree.SaveVersion()
		require.NoError(t, err)
		snapshot, err := tree.GetImmutable(version)
		require.NoError(t, err)

		// delete the key
		_, removed, err := tree.Remove(key)
		require.NoError(t, err)
		require.True(t, removed)

		// simulate rpc queries, concurrent reads query for the deleted key,
		// repopulating the cache with stale data
		done := make(chan struct{})
		var wg sync.WaitGroup
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-done:
					return
				default:
					_, _ = snapshot.Get(key)
				}
			}
		}()

		// save the version, we should never see the deleted key now
		_, _, err = tree.SaveVersion()
		require.NoError(t, err)

		close(done)
		wg.Wait()

		got, err := tree.Get(key)
		require.NoError(t, err)
		require.Nilf(t, got,
			"iteration %d: deleted key should be nil after SaveVersion, got %s", i, got)
	}
}

// TestNodeDB_ReadAfterFastNodeSetAndEvict is a regression test for a race
// condition when a set operation followed by LRU eviction during followed by a
// concurrent read repopulates the cache with the old DB value.
func TestNodeDB_ReadAfterFastNodeSetAndEvict(t *testing.T) {
	const (
		numTargetKeys = 100_000
		numNewKeys    = 10_000
	)

	for i := 0; i < 3; i++ {
		// we use a high flush threshold here to increase the timing window to
		// make this reproducible within a test without it taking too long. the
		// flush threshold prevents BatchWithFlusher from writing to db
		// mid-loop during saveFastNodeAdditions
		opts := []Option{FlushThresholdOption(1 << 30)}
		tree := NewMutableTree(dbm.NewMemDB(), 0, false, NewNopLogger(), opts...)

		// fill the fast node cache with 100k keys (max size is hardcoded to
		// 100k)
		targetKeys := make([][]byte, numTargetKeys)
		for j := range numTargetKeys {
			targetKeys[j] = []byte(fmt.Sprintf("target-%04d", j))
			_, err := tree.Set(targetKeys[j], []byte("old"))
			require.NoError(t, err)
		}

		// save version and snapshot
		_, version, err := tree.SaveVersion()
		require.NoError(t, err)
		snapshot, err := tree.GetImmutable(version)
		require.NoError(t, err)

		// set all keys to new value
		for _, key := range targetKeys {
			_, err = tree.Set(key, []byte("new"))
			require.NoError(t, err)
		}

		for j := 0; j < numNewKeys; j++ {
			// note that we save keys in lexographical order, so we need the
			// pad keys to sort after the target keys so (pad keys start with
			// z), that way we save target keys, and then zapds evict them from
			// the cache
			_, err = tree.Set([]byte(fmt.Sprintf("zpad-%06d", j)), []byte("x"))
			require.NoError(t, err)
		}

		// simulate rpc queries, concurrent reads query for target keys. this
		// will cause fast node cache misses for target keys that were evicted,
		// and bring back up stale values from the tree back into the cache.
		done := make(chan struct{})
		var wg sync.WaitGroup
		for g := 0; g < runtime.NumCPU(); g++ {
			wg.Add(1)
			go func(seed int) {
				defer wg.Done()
				rng := rand.New(rand.NewSource(int64(seed)))
				for {
					select {
					case <-done:
						return
					default:
						_, _ = snapshot.Get(targetKeys[rng.Intn(numTargetKeys)])
					}
				}
			}(g)
		}

		// save the tree, all sets should now persist and we should never see
		// 'old' values for target keys
		_, _, err = tree.SaveVersion()
		require.NoError(t, err)

		close(done)
		wg.Wait()

		// check all target keys, ensure that they have the updated value
		for _, key := range targetKeys {
			got, err := tree.Get(key)
			require.NoError(t, err)
			require.Equalf(
				t, "new", string(got),
				"iteration %d, key %s: expected new, got %s (stale cache)", i, key, got,
			)
		}
	}
}
