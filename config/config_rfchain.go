package config

import (
	"fmt"
	"math/big"
)

const (
	RFChainModeNM      = "nm"
	RFChainModeMM      = "mm"
	RFChainModeRFChain = "rfchain"

	RFChainConsensusName = "blockemulator-pbft"
)

// RFChainCfg holds parameters for the RF-Chain protocol modes (NM / MM / RF-Chain, static or CLPA).
type RFChainCfg struct {
	Enabled            bool     `json:"enabled"             yaml:"enabled"`
	ManagerShardID     int64    `json:"manager_shard_id"    yaml:"manager_shard_id"`
	TimeoutMS          uint64   `json:"timeout_ms"          yaml:"timeout_ms"`
	InitialReputation  int64    `json:"initial_reputation"  yaml:"initial_reputation"`
	MaximumReputation  int64    `json:"maximum_reputation"  yaml:"maximum_reputation"`
	MinimumReputation  int64    `json:"minimum_reputation"  yaml:"minimum_reputation"`
	Reward             int64    `json:"reward"              yaml:"reward"`
	Penalty            int64    `json:"penalty"             yaml:"penalty"`
	BrokerNum          int      `json:"broker_num"          yaml:"broker_num"`
	BrokerLiquid       string   `json:"broker_liquid"       yaml:"broker_liquid"`
	AccountGenesis     string   `json:"account_genesis"     yaml:"account_genesis"`
	FaultRate          int      `json:"fault_rate"          yaml:"fault_rate"`
	FaultBrokers       []int    `json:"fault_brokers"       yaml:"fault_brokers"`
	FaultModes         []string `json:"fault_modes"         yaml:"fault_modes"`
	Seed               int64    `json:"seed"                yaml:"seed"`
	WaveConcurrency    int      `json:"wave_concurrency"    yaml:"wave_concurrency"`
	EnableCryptoCerts  bool     `json:"enable_crypto_certs" yaml:"enable_crypto_certs"`
	StrictConservation bool     `json:"strict_conservation" yaml:"strict_conservation"`
	KeyDir             string   `json:"key_dir"             yaml:"key_dir"`
	AccountNum         int      `json:"account_num"         yaml:"account_num"`
}

// DefaultRFChainCfg returns safe low-CPU defaults matching the RF-Chain thesis model.
func DefaultRFChainCfg(shardNum int64) RFChainCfg {
	return RFChainCfg{
		ManagerShardID:     shardNum,
		TimeoutMS:          1500,
		InitialReputation:  10,
		MaximumReputation:  100,
		MinimumReputation:  1,
		Reward:             1,
		Penalty:            5,
		BrokerNum:          3,
		BrokerLiquid:       "1000000000",
		AccountGenesis:     "10000000",
		FaultRate:          50,
		FaultModes:         []string{"wrong_value", "wrong_receiver", "withhold", "insufficient_liquidity"},
		Seed:               42,
		WaveConcurrency:    8,
		EnableCryptoCerts:  true,
		StrictConservation: true,
		KeyDir:             "./exp/rfkeys/",
		AccountNum:         12,
	}
}

// IsRFChainFamily reports whether the consensus type belongs to the RF-Chain suite.
func (s SystemCfg) IsRFChainFamily() bool {
	switch s.ConsensusType {
	case StaticNMBrokerConsensus,
		StaticMMBrokerConsensus,
		StaticRFChainConsensus,
		CLPANMBrokerConsensus,
		CLPAMMBrokerConsensus,
		CLPARFChainConsensus:
		return true
	default:
		return false
	}
}

// IsDynamicRFChain reports whether the RF-Chain consensus type uses CLPA account migration.
func (s SystemCfg) IsDynamicRFChain() bool {
	switch s.ConsensusType {
	case CLPANMBrokerConsensus, CLPAMMBrokerConsensus, CLPARFChainConsensus:
		return true
	default:
		return false
	}
}

// RFChainMode returns "nm", "mm", or "rfchain" for RF-Chain family consensus types.
func (s SystemCfg) RFChainMode() string {
	switch s.ConsensusType {
	case StaticNMBrokerConsensus, CLPANMBrokerConsensus:
		return RFChainModeNM
	case StaticMMBrokerConsensus, CLPAMMBrokerConsensus:
		return RFChainModeMM
	case StaticRFChainConsensus, CLPARFChainConsensus:
		return RFChainModeRFChain
	default:
		return ""
	}
}

// ApplyRFChainDefaults fills unset fields with safe defaults.
func (r *RFChainCfg) ApplyRFChainDefaults(shardNum int64) {
	def := DefaultRFChainCfg(shardNum)
	if r.ManagerShardID == 0 && shardNum > 0 {
		r.ManagerShardID = shardNum
	}

	if r.TimeoutMS == 0 {
		r.TimeoutMS = def.TimeoutMS
	}

	if r.InitialReputation == 0 {
		r.InitialReputation = def.InitialReputation
	}

	if r.MaximumReputation == 0 {
		r.MaximumReputation = def.MaximumReputation
	}

	if r.MinimumReputation == 0 {
		r.MinimumReputation = def.MinimumReputation
	}

	if r.Reward == 0 {
		r.Reward = def.Reward
	}

	if r.Penalty == 0 {
		r.Penalty = def.Penalty
	}

	if r.BrokerNum <= 0 {
		r.BrokerNum = def.BrokerNum
	}

	if r.BrokerLiquid == "" {
		r.BrokerLiquid = def.BrokerLiquid
	}

	if r.AccountGenesis == "" {
		r.AccountGenesis = def.AccountGenesis
	}

	if len(r.FaultModes) == 0 {
		r.FaultModes = def.FaultModes
	}

	if r.WaveConcurrency <= 0 {
		r.WaveConcurrency = def.WaveConcurrency
	}

	if r.KeyDir == "" {
		r.KeyDir = def.KeyDir
	}

	if r.AccountNum <= 0 {
		r.AccountNum = def.AccountNum
	}
}

// Validate checks RF-Chain configuration invariants.
func (r RFChainCfg) Validate(shardNum, nodeNum int64) error {
	if shardNum < 2 {
		return fmt.Errorf("rfchain requires shard_num >= 2, got %d", shardNum)
	}

	if r.ManagerShardID < shardNum || r.ManagerShardID == 0x7fffffff {
		return fmt.Errorf("rfchain manager_shard_id (%d) must be >= shard_num (%d) and != supervisor ID",
			r.ManagerShardID, shardNum)
	}

	if r.EnableCryptoCerts && (nodeNum < 4 || (nodeNum-1)%3 != 0) {
		return fmt.Errorf("rfchain with crypto certs requires node_num = 3f+1 >= 4, got %d", nodeNum)
	}

	if r.TimeoutMS == 0 {
		return fmt.Errorf("rfchain timeout_ms must be > 0")
	}

	if r.FaultRate < 0 || r.FaultRate > 100 {
		return fmt.Errorf("rfchain fault_rate must be in [0, 100], got %d", r.FaultRate)
	}

	liq, ok := new(big.Int).SetString(r.BrokerLiquid, 10)
	if !ok || liq.Sign() <= 0 {
		return fmt.Errorf("rfchain broker_liquid must be a positive integer string, got %q", r.BrokerLiquid)
	}

	gen, ok := new(big.Int).SetString(r.AccountGenesis, 10)
	if !ok || gen.Sign() <= 0 {
		return fmt.Errorf("rfchain account_genesis must be a positive integer string, got %q", r.AccountGenesis)
	}

	return nil
}
