package rfchain

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"

	"go.etcd.io/bbolt"
)

const (
	rfStateBucket  = "rfchain_state"
	latestStateKey = "latest"
	rfDBFileFmt    = "shard_%d_node_%d/rfchain.db"
)

// StateStore persists the node's deterministic RF-Chain ledger snapshot in BoltDB.
type StateStore struct {
	db *bbolt.DB
}

func NewStateStore(baseDir string, shardID, nodeID int64) (*StateStore, error) {
	fp := filepath.Join(baseDir, fmt.Sprintf(rfDBFileFmt, shardID, nodeID))
	if err := os.MkdirAll(filepath.Dir(fp), 0o755); err != nil {
		return nil, fmt.Errorf("create rfchain bolt dir: %w", err)
	}

	db, err := bbolt.Open(fp, 0o600, nil)
	if err != nil {
		return nil, fmt.Errorf("open rfchain bolt db: %w", err)
	}

	if err = db.Update(func(tx *bbolt.Tx) error {
		_, e := tx.CreateBucketIfNotExists([]byte(rfStateBucket))
		return e
	}); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("init rfchain bucket: %w", err)
	}

	return &StateStore{db: db}, nil
}

func (s *StateStore) Save(state *State) error {
	if s == nil || s.db == nil || state == nil {
		return nil
	}

	raw, err := json.Marshal(state)
	if err != nil {
		return fmt.Errorf("marshal rfchain state: %w", err)
	}

	return s.db.Update(func(tx *bbolt.Tx) error {
		return tx.Bucket([]byte(rfStateBucket)).Put([]byte(latestStateKey), raw)
	})
}

func (s *StateStore) Close() error {
	if s == nil || s.db == nil {
		return nil
	}

	return s.db.Close()
}
