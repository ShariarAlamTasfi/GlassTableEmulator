package message

import (
	"time"

	"github.com/HuangLab-SYSU/block-emulator-x/pkg/rfchain"
)

const (
	RFChainCmdMessageType          = "RFChainCmd"
	RFChainHeaderSigMessageType    = "RFChainHeaderSig"
	RFChainReceiptMessageType      = "RFChainReceipt"
	RFChainBlockInfoMessageType    = "RFChainBlockInfo"
	RFChainSnapshotReqMessageType  = "RFChainSnapshotReq"
	RFChainSnapshotRespMessageType = "RFChainSnapshotResp"
)

// RFChainCmdMsg delivers one or more signed RF-Chain commands to a shard leader.
type RFChainCmdMsg struct {
	Commands []rfchain.Command
}

// RFChainHeaderSigMsg carries one replica's Ed25519 signature over a committed RF-Chain BlockHeader.
type RFChainHeaderSigMsg struct {
	Domain      string
	Height      uint64
	HeaderHash  string
	Attestation rfchain.Attestation
}

// RFChainReceiptMsg delivers quorum-certified RF-Chain execution receipts to the Supervisor.
type RFChainReceiptMsg struct {
	Certificate      rfchain.Certificate
	Epoch            int64
	ShardID          int64
	BlockProposeTime time.Time
	BlockCommitTime  time.Time
}

// RFChainTxSummary summarizes one finalized RF-Chain tx for CLPA graph & epoch stats.
type RFChainTxSummary struct {
	ID         string
	OpType     string
	EventType  string
	Reason     string
	Sender     [20]byte
	Recipient  [20]byte
	IsInternal bool
}

// RFChainBlockInfoMsg reports one committed block's epoch, traffic bytes, and tx summaries.
type RFChainBlockInfoMsg struct {
	Domain           string
	ShardID          int64
	Epoch            int64
	BlockHeight      uint64
	Txs              []RFChainTxSummary
	BlockProposeTime time.Time
	BlockCommitTime  time.Time
	BytesSent        uint64
	BytesRecv        uint64
}

// RFChainSnapshotReqMsg asks every consensus node to report its durable RF-Chain state.
type RFChainSnapshotReqMsg struct {
	RequestID string
}

// RFChainSnapshotRespMsg returns one replica's durable state snapshot for conservation & agreement audit.
type RFChainSnapshotRespMsg struct {
	RequestID string
	ShardID   int64
	NodeID    int64
	Domain    string
	Height    uint64
	StateRoot string
	StateJSON []byte
	BytesSent uint64
	BytesRecv uint64
}
