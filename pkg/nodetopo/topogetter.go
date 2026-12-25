package nodetopo

import (
	"fmt"
	"sync"
)

const SupervisorShardID = 0x7fffffff

type TopoGetter struct {
	leaders        map[int64]NodeInfo
	shard2nodes    map[int64][]NodeInfo
	managerShardID int64
	mux            sync.Mutex
}

func NewTopoGetter(l map[int64]NodeInfo, s map[int64][]NodeInfo) *TopoGetter {
	return &TopoGetter{
		leaders:        l,
		shard2nodes:    s,
		managerShardID: -1,
	}
}

func (t *TopoGetter) SetTopoGetter(infoSet map[int64]map[int64]string) error {
	t.mux.Lock()
	defer t.mux.Unlock()

	t.leaders = make(map[int64]NodeInfo)
	t.shard2nodes = make(map[int64][]NodeInfo)

	for shard, shardInfo := range infoSet {
		for node := range shardInfo {
			t.shard2nodes[shard] = append(t.shard2nodes[shard], NodeInfo{ShardID: shard, NodeID: node})
			if node == 0 {
				t.leaders[shard] = NodeInfo{ShardID: shard, NodeID: node}
			}
		}
	}

	t.leaders[SupervisorShardID] = NodeInfo{ShardID: SupervisorShardID, NodeID: int64(0)}
	t.shard2nodes[SupervisorShardID] = append(
		t.shard2nodes[SupervisorShardID],
		NodeInfo{ShardID: SupervisorShardID, NodeID: int64(0)},
	)

	return nil
}

func (t *TopoGetter) GetSupervisor() (NodeInfo, error) {
	t.mux.Lock()
	defer t.mux.Unlock()

	if leader, ok := t.leaders[SupervisorShardID]; ok {
		return leader, nil
	}

	return NodeInfo{}, fmt.Errorf("no supervisor found")
}

func (t *TopoGetter) GetNodesInShard(shardID int64) ([]NodeInfo, error) {
	t.mux.Lock()
	defer t.mux.Unlock()

	if v, ok := t.shard2nodes[shardID]; ok {
		return v, nil
	}

	return nil, fmt.Errorf("shard %d not found", shardID)
}

func (t *TopoGetter) GetLeader(shardID int64) (NodeInfo, error) {
	t.mux.Lock()
	defer t.mux.Unlock()

	if v, ok := t.leaders[shardID]; ok {
		return v, nil
	}

	return NodeInfo{}, fmt.Errorf("shard %d not found", shardID)
}

func (t *TopoGetter) ChangeLeader(shardID int64, info NodeInfo) error {
	t.mux.Lock()
	defer t.mux.Unlock()

	if _, ok := t.leaders[shardID]; !ok {
		return fmt.Errorf("shard %d not found", shardID)
	}

	t.leaders[shardID] = info

	return nil
}

func (t *TopoGetter) GetAllLeaders() ([]NodeInfo, error) {
	t.mux.Lock()
	defer t.mux.Unlock()

	ret := make([]NodeInfo, 0, len(t.leaders))

	for _, v := range t.leaders {
		if v.ShardID == SupervisorShardID || v.ShardID == t.managerShardID {
			continue
		}

		ret = append(ret, v)
	}

	return ret, nil
}

func (t *TopoGetter) SetManagerShardID(shardID int64) {
	t.mux.Lock()
	defer t.mux.Unlock()

	t.managerShardID = shardID
}

func (t *TopoGetter) GetManagerShardID() int64 {
	t.mux.Lock()
	defer t.mux.Unlock()

	return t.managerShardID
}

func (t *TopoGetter) GetManagerLeader() (NodeInfo, error) {
	t.mux.Lock()
	defer t.mux.Unlock()

	if t.managerShardID < 0 {
		return NodeInfo{}, fmt.Errorf("manager shard is not configured")
	}

	if v, ok := t.leaders[t.managerShardID]; ok {
		return v, nil
	}

	return NodeInfo{}, fmt.Errorf("manager shard %d not found", t.managerShardID)
}

func (t *TopoGetter) GetManagerNodes() ([]NodeInfo, error) {
	t.mux.Lock()
	defer t.mux.Unlock()

	if t.managerShardID < 0 {
		return nil, fmt.Errorf("manager shard is not configured")
	}

	if v, ok := t.shard2nodes[t.managerShardID]; ok {
		return v, nil
	}

	return nil, fmt.Errorf("manager shard %d not found", t.managerShardID)
}
