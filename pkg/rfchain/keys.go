package rfchain

import (
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"fmt"

	"github.com/HuangLab-SYSU/block-emulator-x/config"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/core/account"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/partition"
)

// DomainName returns the canonical RF-Chain domain identifier for a shard.
func DomainName(shardID, managerShardID int64) string {
	if shardID == managerShardID {
		return fmt.Sprintf("MS%d", shardID)
	}

	return fmt.Sprintf("TS%d", shardID)
}

// MemberID returns the canonical committee member identifier for one node.
func MemberID(shardID, managerShardID, nodeID int64) string {
	return fmt.Sprintf("%s-N%d", DomainName(shardID, managerShardID), nodeID)
}

// ActorAddress derives a deterministic 20-byte account.Address from an RF-Chain seed & label.
func ActorAddress(seed int64, label string) account.Address {
	sum := sha256.Sum256(fmt.Appendf(nil, "rfchain-addr-v1:%d:%s", seed, label))
	var addr account.Address
	copy(addr[:], sum[:20])

	return addr
}

// AddrToID converts a 20-byte account.Address to its canonical RF-Chain actor ID string.
func AddrToID(addr account.Address) string {
	return "0x" + hex.EncodeToString(addr[:])
}

// IDToAddr parses a canonical 0x-prefixed 20-byte hex actor ID into an account.Address.
func IDToAddr(id string) (account.Address, error) {
	var addr account.Address
	if len(id) != 42 || id[:2] != "0x" {
		return addr, fmt.Errorf("invalid actor address %q", id)
	}

	b, err := hex.DecodeString(id[2:])
	if err != nil || len(b) != 20 {
		return addr, fmt.Errorf("decode actor address %q: %w", id, err)
	}

	copy(addr[:], b)

	return addr, nil
}

// DeriveKey returns a deterministic Ed25519 keypair from a cluster seed and domain-separated label.
func DeriveKey(seed int64, label string) ed25519.PrivateKey {
	buf := make([]byte, 8)
	binary.BigEndian.PutUint64(buf, uint64(seed))
	h := sha256.New()
	h.Write([]byte("rfchain-key-v1:"))
	h.Write(buf)
	h.Write([]byte(":"))
	h.Write([]byte(label))

	return ed25519.NewKeyFromSeed(h.Sum(nil))
}

// ClusterMaterial holds the deterministic RF-Chain config, identities, and Ed25519 keys.
type ClusterMaterial struct {
	Config      Config
	Accounts    []account.Address
	Brokers     []account.Address
	AccountKeys map[string]ed25519.PrivateKey
	BrokerKeys  map[string]ed25519.PrivateKey
	NodeKeys    map[string]ed25519.PrivateKey
}

// BuildClusterMaterial generates identical deterministic keys & RF-Chain genesis across all nodes.
func BuildClusterMaterial(sys config.SystemCfg) *ClusterMaterial {
	rc := sys.RFChain
	rc.ApplyRFChainDefaults(sys.ShardNum)

	mgrDomain := DomainName(rc.ManagerShardID, rc.ManagerShardID)
	cfg := Config{
		Network:           fmt.Sprintf("blockemulator-x-rfchain-s%d", rc.Seed),
		Committees:        make(map[string]Committee),
		AccountKeys:       make(map[string]string),
		Genesis:           make(map[string]map[string]string),
		Manager:           mgrDomain,
		TimeoutTicks:      rc.TimeoutMS,
		InitialReputation: rc.InitialReputation,
		MaximumReputation: rc.MaximumReputation,
		MinimumReputation: rc.MinimumReputation,
		Reward:            rc.Reward,
		Penalty:           rc.Penalty,
		ClockAccount:      AddrToID(ActorAddress(rc.Seed, "clock")),
		Consensus:         config.RFChainConsensusName,
		BatchCapacity:     int(sys.BlockSizeLimit),
		DynamicSharding:   sys.IsDynamicRFChain(),
	}

	mat := &ClusterMaterial{
		Config:      cfg,
		AccountKeys: make(map[string]ed25519.PrivateKey),
		BrokerKeys:  make(map[string]ed25519.PrivateKey),
		NodeKeys:    make(map[string]ed25519.PrivateKey),
	}

	// Register clock account key.
	clockKey := DeriveKey(rc.Seed, "clock")
	mat.Config.AccountKeys[mat.Config.ClockAccount] = hex.EncodeToString(clockKey.Public().(ed25519.PublicKey))

	// Register committee members for TX shards 0..k-1 and Manager Shard.
	allShards := make([]int64, 0, sys.ShardNum+1)
	for s := int64(0); s < sys.ShardNum; s++ {
		allShards = append(allShards, s)
	}

	allShards = append(allShards, rc.ManagerShardID)

	for _, s := range allShards {
		domain := DomainName(s, rc.ManagerShardID)
		mat.Config.Genesis[domain] = make(map[string]string)

		members := make([]Member, 0, sys.NodeNum)
		for n := int64(0); n < sys.NodeNum; n++ {
			mid := MemberID(s, rc.ManagerShardID, n)
			k := DeriveKey(rc.Seed, "node:"+mid)
			mat.NodeKeys[mid] = k
			members = append(members, Member{
				ID:        mid,
				PublicKey: hex.EncodeToString(k.Public().(ed25519.PublicKey)),
				ShardID:   s,
				NodeID:    n,
			})
		}

		mat.Config.Committees[domain] = Committee{Members: members}
	}

	// Seed deterministic brokers on EVERY TX shard so any cross-shard route (e.g. TS0->TS2) works.
	for i := range rc.BrokerNum {
		label := fmt.Sprintf("broker:%d", i)
		addr := ActorAddress(rc.Seed, label)
		id := AddrToID(addr)
		k := DeriveKey(rc.Seed, label)
		mat.Brokers = append(mat.Brokers, addr)
		mat.BrokerKeys[id] = k
		mat.Config.AccountKeys[id] = hex.EncodeToString(k.Public().(ed25519.PublicKey))

		for s := int64(0); s < sys.ShardNum; s++ {
			domain := DomainName(s, rc.ManagerShardID)
			mat.Config.Genesis[domain][id] = rc.BrokerLiquid
		}
	}

	// Seed deterministic ordinary accounts in their DefaultAccountLoc home TX shard.
	for i := range rc.AccountNum {
		label := fmt.Sprintf("account:%d", i)
		addr := ActorAddress(rc.Seed, label)
		id := AddrToID(addr)
		k := DeriveKey(rc.Seed, label)
		mat.Accounts = append(mat.Accounts, addr)
		mat.AccountKeys[id] = k
		mat.Config.AccountKeys[id] = hex.EncodeToString(k.Public().(ed25519.PublicKey))

		homeShard := partition.DefaultAccountLoc(addr, sys.ShardNum)
		domain := DomainName(homeShard, rc.ManagerShardID)
		mat.Config.Genesis[domain][id] = rc.AccountGenesis
	}

	return mat
}
