package rfchain

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
)

// BlockHeader is the immutable, quorum-finalized shard block header binding both
// the RF-Chain StateRoot and the Merkle root of executed (Command, Event) leaves.
type BlockHeader struct {
	Network            string `json:"network"`
	Domain             string `json:"domain"`
	Height             uint64 `json:"height"`
	Previous           string `json:"previous"`
	Timestamp          uint64 `json:"timestamp"`
	StateRoot          string `json:"state_root"`
	TransactionsRoot   string `json:"transactions_root"`
	TransactionsCount  uint64 `json:"transactions_count"`
	ConsensusEntryHash string `json:"consensus_entry_hash,omitempty"`
}

// ExecutedTransaction pairs one submitted Command with its deterministic Event.
type ExecutedTransaction struct {
	Command Command `json:"command"`
	Event   Event   `json:"event"`
}

// MerkleStep records one sibling hash and whether it sits on the left side.
type MerkleStep struct {
	Hash string `json:"hash"`
	Left bool   `json:"left"`
}

// BlockProof authenticates Merkle inclusion of one ExecutedTransaction inside BlockHeader.
type BlockProof struct {
	Header      BlockHeader         `json:"header"`
	Transaction ExecutedTransaction `json:"transaction"`
	LeafIndex   uint64              `json:"leaf_index"`
	Path        []MerkleStep        `json:"path"`
}

func blockHeaderBytes(header BlockHeader) []byte {
	b, _ := json.Marshal(header)
	return append([]byte("rfchain-block-finality-v3:"), b...)
}

func BlockHeaderHash(header BlockHeader) string {
	b, _ := json.Marshal(header)
	payload := append([]byte{2}, []byte("rfchain-block-header-v3:")...)
	payload = append(payload, b...)
	h := sha256.Sum256(payload)

	return hex.EncodeToString(h[:])
}

func GenesisPreviousHash() string {
	var zero [sha256.Size]byte
	return hex.EncodeToString(zero[:])
}

func transactionLeaf(tx ExecutedTransaction) string {
	b, _ := json.Marshal(tx)
	payload := append([]byte{0}, []byte("rfchain-transaction-v3:")...)
	payload = append(payload, b...)
	h := sha256.Sum256(payload)

	return hex.EncodeToString(h[:])
}

func canonicalHash(value string) bool {
	b, err := hex.DecodeString(value)
	return err == nil && len(b) == sha256.Size && hex.EncodeToString(b) == value
}

func merkleParent(left, right string) (string, error) {
	if !canonicalHash(left) || !canonicalHash(right) {
		return "", errors.New("noncanonical Merkle child hash")
	}

	l, _ := hex.DecodeString(left)
	r, _ := hex.DecodeString(right)
	payload := make([]byte, 1, 1+2*sha256.Size)
	payload[0] = 1
	payload = append(payload, l...)
	payload = append(payload, r...)
	h := sha256.Sum256(payload)

	return hex.EncodeToString(h[:]), nil
}

func validateBlockHeader(header BlockHeader) error {
	if header.Network == "" || header.Domain == "" || header.Height == 0 ||
		header.Timestamp == 0 || header.TransactionsCount == 0 {
		return errors.New("invalid block context")
	}

	if !canonicalHash(header.Previous) || !canonicalHash(header.StateRoot) ||
		!canonicalHash(header.TransactionsRoot) {
		return errors.New("noncanonical block hash")
	}

	if header.ConsensusEntryHash != "" && !canonicalHash(header.ConsensusEntryHash) {
		return errors.New("noncanonical consensus entry hash")
	}

	return nil
}

// BuildBlockMerkleLevels computes Merkle tree levels once for all executed txs in a block.
func BuildBlockMerkleLevels(transactions []ExecutedTransaction) ([][]string, error) {
	if len(transactions) == 0 {
		return nil, errors.New("empty block body")
	}

	leaves := make([]string, len(transactions))
	for i, tx := range transactions {
		if err := validateExecutedTransaction(tx); err != nil {
			return nil, fmt.Errorf("block transaction %d: %w", i, err)
		}

		leaves[i] = transactionLeaf(tx)
	}

	levels := [][]string{leaves}

	for len(levels[len(levels)-1]) > 1 {
		prev := levels[len(levels)-1]
		next := make([]string, 0, (len(prev)+1)/2)

		for i := 0; i < len(prev); i += 2 {
			right := i + 1
			if right == len(prev) {
				right = i
			}

			parent, err := merkleParent(prev[i], prev[right])
			if err != nil {
				return nil, err
			}

			next = append(next, parent)
		}

		levels = append(levels, next)
	}

	return levels, nil
}

// BlockProofFromLevels extracts one inclusion proof from precomputed Merkle levels.
func BlockProofFromLevels(
	header BlockHeader,
	tx ExecutedTransaction,
	index uint64,
	levels [][]string,
) (BlockProof, error) {
	if len(levels) == 0 || index >= uint64(len(levels[0])) {
		return BlockProof{}, errors.New("invalid shared Merkle levels or index")
	}

	header.TransactionsRoot = levels[len(levels)-1][0]
	header.TransactionsCount = uint64(len(levels[0]))

	if err := validateBlockHeader(header); err != nil {
		return BlockProof{}, err
	}

	proof := BlockProof{Header: header, LeafIndex: index, Path: []MerkleStep{}}
	if err := copyWire(tx, &proof.Transaction); err != nil {
		return BlockProof{}, err
	}

	pos := index
	for _, level := range levels[:len(levels)-1] {
		sibling := pos ^ 1
		if sibling >= uint64(len(level)) {
			sibling = pos
		}

		proof.Path = append(proof.Path, MerkleStep{Hash: level[sibling], Left: pos%2 == 1})
		pos /= 2
	}

	return proof, nil
}

// VerifyBlockProof authenticates Merkle inclusion and bindings against Entry.
func VerifyBlockProof(entry Entry, proof *BlockProof) error {
	if proof == nil {
		return errors.New("missing finalized block proof")
	}

	h := proof.Header
	if err := validateBlockHeader(h); err != nil {
		return err
	}

	if h.Network != entry.Network || h.Domain != entry.Domain || h.Height != entry.Height ||
		h.Previous != entry.Previous || h.Timestamp != entry.Timestamp || h.StateRoot != entry.StateRoot {
		return errors.New("block header does not bind executed entry")
	}

	if CommandHash(proof.Transaction.Command) != entry.CommandHash ||
		Hash(proof.Transaction.Event) != Hash(entry.Event) {
		return errors.New("block transaction does not bind command and event")
	}

	if err := validateExecutedTransaction(proof.Transaction); err != nil {
		return err
	}

	if proof.LeafIndex >= h.TransactionsCount {
		return errors.New("Merkle leaf index outside signed block")
	}

	value := transactionLeaf(proof.Transaction)
	pos, count := proof.LeafIndex, h.TransactionsCount
	pathIdx := 0

	for count > 1 {
		if pathIdx >= len(proof.Path) {
			return errors.New("truncated Merkle path")
		}

		step := proof.Path[pathIdx]
		if !canonicalHash(step.Hash) || step.Left != (pos%2 == 1) {
			return errors.New("invalid Merkle sibling or direction")
		}

		if pos == count-1 && count%2 == 1 && step.Hash != value {
			return errors.New("invalid odd Merkle leaf duplication")
		}

		var err error
		if step.Left {
			value, err = merkleParent(step.Hash, value)
		} else {
			value, err = merkleParent(value, step.Hash)
		}

		if err != nil {
			return err
		}

		pos /= 2
		count = count/2 + count%2
		pathIdx++
	}

	if pathIdx != len(proof.Path) {
		return errors.New("extra Merkle path steps")
	}

	if value != h.TransactionsRoot {
		return errors.New("Merkle inclusion root mismatch")
	}

	return nil
}

func isValidFailureReason(reason string) bool {
	return reason == "timeout" ||
		reason == "wrong_receiver" ||
		reason == "wrong_value" ||
		reason == "insufficient_liquidity"
}

var allowedEvents = map[string][]string{
	OpFund:           {"funded"},
	OpRegister:       {"registered"},
	OpTransfer:       {"transferred"},
	OpUnavailable:    {"unavailable"},
	OpReserve:        {"reserved"},
	OpSourcePay:      {"source_paid"},
	OpSourceCancel:   {"source_cancelled"},
	OpSourceRollback: {"source_rolled_back"},
	OpArm:            {"armed"},
	OpAttempt:        {"paid", "closed"},
	OpTick:           {"ticked"},
	OpClose:          {"closed"},
	OpFinish:         {"finished"},
	OpCompensate:     {"compensation_authorized"},
	OpDeliver:        {"compensated"},
	OpAck:            {"acked"},
	OpCancel:         {"cancelled"},
}

func validateExecutedTransaction(tx ExecutedTransaction) error {
	c, e := tx.Command, tx.Event
	if c.Type == OpBatch || len(c.Batch) != 0 || len(e.Batch) != 0 {
		return errors.New("block leaves must be individual commands and events")
	}

	if c.ID == "" || e.ID == "" {
		return errors.New("missing command or executed event ID")
	}

	found := false
	for _, kind := range allowedEvents[c.Type] {
		if kind == e.Type {
			found = true
			break
		}
	}

	if !found {
		return errors.New("executed event does not match command operation")
	}

	if c.Type == OpFund || c.Type == OpRegister || c.Type == OpTick {
		return validateNonPaymentExecuted(c, e)
	}

	return validatePaymentExecuted(c, e)
}

func validateNonPaymentExecuted(c Command, e Event) error {
	if c.Payment != nil || e.Payment != nil {
		return errors.New("nonpayment command carries payment terms")
	}

	if c.Type == OpTick {
		if e.ID != c.ID || e.BrokerID != "" || e.Value != "" || e.Liquid != "" ||
			e.Gamma != 0 || e.Reason != "" || e.Deadline != 0 {
			return errors.New("tick event binding mismatch")
		}

		return nil
	}

	if e.BrokerID != c.BrokerID || c.BrokerID == "" || e.Reason != "" || e.Deadline != 0 {
		return errors.New("funding broker binding mismatch")
	}

	if _, err := positive(e.Value); err != nil {
		return err
	}

	if _, err := positive(e.Liquid); err != nil {
		return err
	}

	if c.Type == OpFund {
		if e.ID != c.ID || e.Liquid != c.Liquid || e.Gamma != c.Gamma || (c.Value != "" && e.Value != c.Value) {
			return errors.New("funding command/event mismatch")
		}

		return nil
	}

	var funding *Event
	for _, parent := range c.Proofs {
		p := parent.Entry.Event
		if p.Type == "funded" && p.BrokerID == c.BrokerID {
			if funding != nil {
				return errors.New("ambiguous registered funding")
			}

			cp := p
			funding = &cp
		}
	}

	if funding == nil || funding.ID != e.ID || funding.Value != e.Value ||
		funding.Liquid != e.Liquid || funding.Gamma != e.Gamma {
		return errors.New("registration does not bind funding transaction")
	}

	return nil
}

func validatePaymentExecuted(c Command, e Event) error {
	if c.Payment == nil || e.Payment == nil || *c.Payment != *e.Payment ||
		e.ID != c.Payment.ID || e.BrokerID != "" || e.Liquid != "" || e.Gamma != 0 {
		return errors.New("command/event payment binding mismatch")
	}

	if _, err := positive(c.Payment.Value); err != nil {
		return err
	}

	if c.Type == OpCompensate || c.Type == OpDeliver {
		if e.Value != c.Payment.Value {
			return errors.New("compensation value binding mismatch")
		}
	} else if e.Value != "" {
		return errors.New("unexpected event value")
	}

	if e.Type == "closed" || c.Type == OpCompensate || c.Type == OpDeliver || c.Type == OpSourceRollback {
		if !isValidFailureReason(e.Reason) {
			return errors.New("unknown executed failure reason")
		}
	} else if c.Type == OpCancel && e.Reason != "" {
		if !isValidFailureReason(e.Reason) {
			return errors.New("unknown executed cancellation reason")
		}
	} else if e.Reason != "" {
		return errors.New("unexpected executed failure reason")
	}

	if c.Type == OpAttempt {
		if c.Attempt == nil {
			return errors.New("missing included broker attempt")
		}

		if e.Type == "paid" && (c.Attempt.Recipient != c.Payment.Recipient || c.Attempt.Value != c.Payment.Value) {
			return errors.New("paid event does not bind intended broker attempt")
		}

		if e.Reason == "wrong_receiver" && c.Attempt.Recipient == c.Payment.Recipient {
			return errors.New("wrong receiver event contradicts included attempt")
		}

		if e.Reason == "wrong_value" &&
			(c.Attempt.Recipient != c.Payment.Recipient || c.Attempt.Value == c.Payment.Value) {
			return errors.New("wrong value event contradicts included attempt")
		}
	}

	return nil
}
