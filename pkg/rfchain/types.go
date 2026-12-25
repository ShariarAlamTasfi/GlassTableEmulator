// Package rfchain implements the RF-Chain rollback-free cross-shard broker protocol
// integrated into BlockEmulator-X with Ed25519 signatures, collateral escrow,
// reputation accounting, Merkle inclusion proofs, and MM rollback comparison mode.
package rfchain

// Member identifies a consensus replica in a shard committee.
type Member struct {
	ID        string `json:"id"`
	PublicKey string `json:"public_key"`
	ShardID   int64  `json:"shard_id"`
	NodeID    int64  `json:"node_id"`
}

// Committee lists all members of one shard (TX shard or Manager Shard).
type Committee struct {
	Members []Member `json:"members"`
}

// Config holds the canonical deterministic RF-Chain network specification shared by all nodes.
type Config struct {
	Network           string                       `json:"network"`
	Committees        map[string]Committee         `json:"committees"`
	AccountKeys       map[string]string            `json:"account_keys"`
	Genesis           map[string]map[string]string `json:"genesis"`
	Manager           string                       `json:"manager"`
	TimeoutTicks      uint64                       `json:"timeout_ticks"`
	InitialReputation int64                        `json:"initial_reputation"`
	MaximumReputation int64                        `json:"maximum_reputation"`
	MinimumReputation int64                        `json:"minimum_reputation"`
	Reward            int64                        `json:"reward"`
	Penalty           int64                        `json:"penalty"`
	ClockAccount      string                       `json:"clock_account"`
	Consensus         string                       `json:"consensus,omitempty"`
	BatchCapacity     int                          `json:"batch_capacity,omitempty"`
	DynamicSharding   bool                         `json:"dynamic_sharding,omitempty"`
}

// PaymentTerms binds a cross-shard or direct transfer immutably across shards.
type PaymentTerms struct {
	ID          string `json:"id"`
	Source      string `json:"source"`
	Destination string `json:"destination"`
	Sender      string `json:"sender"`
	Recipient   string `json:"recipient"`
	Broker      string `json:"broker"`
	Value       string `json:"value"`
	Nonce       uint64 `json:"nonce"`
}

// Attempt records what a broker actually submitted on the destination shard.
type Attempt struct {
	Recipient string `json:"recipient"`
	Value     string `json:"value"`
}

// Command is one signed RF-Chain state-transition instruction.
type Command struct {
	Type            string        `json:"type"`
	ID              string        `json:"id"`
	Actor           string        `json:"actor,omitempty"`
	Signature       string        `json:"signature,omitempty"`
	BrokerSignature string        `json:"broker_signature,omitempty"`
	Payment         *PaymentTerms `json:"payment,omitempty"`
	BrokerID        string        `json:"broker_id,omitempty"`
	Value           string        `json:"value,omitempty"`
	Liquid          string        `json:"liquid,omitempty"`
	Gamma           int64         `json:"gamma_millionths,omitempty"`
	Tick            uint64        `json:"tick,omitempty"`
	Proofs          []Certificate `json:"proofs,omitempty"`
	Attempt         *Attempt      `json:"attempt,omitempty"`
	Batch           []Command     `json:"batch,omitempty"`
}

// Event is the deterministic output produced by executing a Command.
type Event struct {
	Type         string        `json:"type"`
	ID           string        `json:"id"`
	Payment      *PaymentTerms `json:"payment,omitempty"`
	BrokerID     string        `json:"broker_id,omitempty"`
	Value        string        `json:"value,omitempty"`
	Liquid       string        `json:"liquid,omitempty"`
	Gamma        int64         `json:"gamma_millionths,omitempty"`
	Reason       string        `json:"reason,omitempty"`
	Deadline     uint64        `json:"deadline,omitempty"`
	Timestamp    uint64        `json:"timestamp,omitempty"`
	TimeoutTicks uint64        `json:"timeout_ticks,omitempty"`
	Batch        []Event       `json:"batch,omitempty"`
}

// Entry binds a state transition into the shard's hash-linked log.
type Entry struct {
	Network     string `json:"network"`
	Domain      string `json:"domain"`
	Height      uint64 `json:"height"`
	Previous    string `json:"previous"`
	CommandHash string `json:"command_hash"`
	StateRoot   string `json:"state_root"`
	Timestamp   uint64 `json:"timestamp"`
	Event       Event  `json:"event"`
}

// Attestation is one replica's Ed25519 signature over a finalized BlockHeader.
type Attestation struct {
	Member    string `json:"member"`
	Signature string `json:"signature"`
}

// Certificate proves a command finalized with a quorum of committee signatures.
type Certificate struct {
	Phase      string        `json:"phase"`
	Entry      Entry         `json:"entry"`
	Signatures []Attestation `json:"signatures"`
	Block      *BlockProof   `json:"block,omitempty"`
}

// RF-Chain operation type strings.
const (
	OpBatch          = "batch"
	OpFund           = "fund"
	OpTransfer       = "transfer"
	OpUnavailable    = "unavailable"
	OpRegister       = "register"
	OpReserve        = "reserve"
	OpSourcePay      = "source_pay"
	OpArm            = "arm"
	OpAttempt        = "attempt"
	OpTick           = "tick"
	OpClose          = "close"
	OpFinish         = "finish"
	OpCompensate     = "compensate"
	OpDeliver        = "deliver"
	OpAck            = "ack"
	OpSourceCancel   = "source_cancel"
	OpSourceRollback = "source_rollback"
	OpCancel         = "cancel"
)

// Compact numeric opcode mapping stored in RLP-safe transaction.RFChainTxOpt.RFChainOp.
const (
	CodeNone uint8 = iota
	CodeFund
	CodeRegister
	CodeTransfer
	CodeUnavailable
	CodeReserve
	CodeSourcePay
	CodeSourceCancel
	CodeSourceRollback
	CodeArm
	CodeAttempt
	CodeClose
	CodeFinish
	CodeCompensate
	CodeDeliver
	CodeAck
	CodeCancel
	CodeTick
	CodeBatch
)

// OpCode maps an RF-Chain string op name to its compact RLP-safe uint8 opcode.
func OpCode(op string) uint8 {
	switch op {
	case OpFund:
		return CodeFund
	case OpRegister:
		return CodeRegister
	case OpTransfer:
		return CodeTransfer
	case OpUnavailable:
		return CodeUnavailable
	case OpReserve:
		return CodeReserve
	case OpSourcePay:
		return CodeSourcePay
	case OpSourceCancel:
		return CodeSourceCancel
	case OpSourceRollback:
		return CodeSourceRollback
	case OpArm:
		return CodeArm
	case OpAttempt:
		return CodeAttempt
	case OpClose:
		return CodeClose
	case OpFinish:
		return CodeFinish
	case OpCompensate:
		return CodeCompensate
	case OpDeliver:
		return CodeDeliver
	case OpAck:
		return CodeAck
	case OpCancel:
		return CodeCancel
	case OpTick:
		return CodeTick
	case OpBatch:
		return CodeBatch
	default:
		return CodeNone
	}
}
