package txblockop

import (
	"context"
	"crypto/ed25519"
	"encoding/json"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/HuangLab-SYSU/block-emulator-x/config"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/chain"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/core/block"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/core/transaction"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/message"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/network"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/nodetopo"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/rfchain"
)

type trafficMeter interface {
	TrafficBytes() (uint64, uint64)
}

type pendingRFBlock struct {
	result           *chain.RFChainBlockResult
	epoch            int64
	blockProposeTime time.Time
	blockCommitTime  time.Time
	emitted          bool
}

// RFChainTxBlockOp handles block proposal, commit, Ed25519 quorum attestation,
// and receipt delivery for both TX shards and the Manager Shard in RF-Chain modes.
type RFChainTxBlockOp struct {
	c        *chain.Chain
	conn     *network.ConnHandler
	resolver nodetopo.NodeMapper
	cfg      config.ConsensusNodeCfg
	lp       config.LocalParams

	memberID string
	nodeKey  ed25519.PrivateKey
	quorum   int

	mu          sync.Mutex
	pendingMeta map[string]*pendingRFBlock
	pendingSigs map[string]map[string]rfchain.Attestation
}

func NewRFChainTxBlockOp(
	c *chain.Chain,
	conn *network.ConnHandler,
	rs nodetopo.NodeMapper,
	cfg config.ConsensusNodeCfg,
	lp config.LocalParams,
) *RFChainTxBlockOp {
	mat := rfchain.BuildClusterMaterial(cfg.SystemCfg)
	mid := rfchain.MemberID(lp.ShardID, cfg.RFChain.ManagerShardID, lp.NodeID)
	q := rfchain.Quorum(int(cfg.NodeNum))
	if !cfg.RFChain.EnableCryptoCerts {
		q = 1
	}

	return &RFChainTxBlockOp{
		c:           c,
		conn:        conn,
		resolver:    rs,
		cfg:         cfg,
		lp:          lp,
		memberID:    mid,
		nodeKey:     mat.NodeKeys[mid],
		quorum:      q,
		pendingMeta: make(map[string]*pendingRFBlock),
		pendingSigs: make(map[string]map[string]rfchain.Attestation),
	}
}

// Chain returns the underlying chain for snapshot queries.
func (r *RFChainTxBlockOp) Chain() *chain.Chain {
	return r.c
}

// TrafficBytes reports gRPC payload traffic bytes if the transport supports metering.
func (r *RFChainTxBlockOp) TrafficBytes() (uint64, uint64) {
	if m, ok := r.conn.P2PConn.(trafficMeter); ok {
		return m.TrafficBytes()
	}

	return 0, 0
}

// BuildTxBlockProposal filters invalid commands against cloned state so a single bad tx
// never stalls a block, then constructs a deterministic block proposal.
func (r *RFChainTxBlockOp) BuildTxBlockProposal(
	ctx context.Context,
	txs []transaction.Transaction,
) (*message.Proposal, error) {
	cmds := make([]rfchain.Command, 0, len(txs))
	txByID := make(map[string]transaction.Transaction, len(txs))

	for _, tx := range txs {
		if tx.TxType() != transaction.RFChainTxType {
			continue
		}

		var cmd rfchain.Command
		if err := json.Unmarshal(tx.PayloadJSON, &cmd); err != nil {
			slog.WarnContext(ctx, "skip undecodable rfchain tx", "err", err)
			continue
		}

		cmds = append(cmds, cmd)
		txByID[cmd.ID] = tx
	}

	if len(cmds) == 0 {
		return nil, nil
	}

	blockClock := uint64(max(0, time.Now().UnixMilli()))
	validCmds, err := r.c.PreviewRFChainBatch(cmds, blockClock)
	if err != nil {
		return nil, fmt.Errorf("preview rfchain batch: %w", err)
	}

	if len(validCmds) == 0 {
		return nil, nil
	}

	validTxs := make([]transaction.Transaction, 0, len(validCmds))
	for _, cmd := range validCmds {
		validTxs = append(validTxs, txByID[cmd.ID])
	}

	b, err := r.c.GenerateBlock(
		ctx,
		r.lp.WalletAddr,
		block.TxBlockType,
		block.Body{TxList: validTxs},
		block.MigrationOpt{},
	)
	if err != nil {
		return nil, fmt.Errorf("chain.GenerateBlock failed: %w", err)
	}

	return message.WrapProposal(b), nil
}

// BlockCommitAndDeliver commits the finalized block, signs its RF-Chain header,
// forwards signatures to the shard leader, and emits block info + certified receipts.
func (r *RFChainTxBlockOp) BlockCommitAndDeliver(ctx context.Context, isLeader bool, b *block.Block) error {
	if err := r.c.AddBlock(ctx, b); err != nil {
		return fmt.Errorf("chain.AddBlock failed: %w", err)
	}

	commitTime := time.Now()
	slog.InfoContext(ctx, "rfchain block committed",
		"domain", r.c.RFChainDomain(), "height", b.Number, "txs", len(b.TxList))

	res, hasRF := r.c.GetLastRFChainResult(b.Number)

	if hasRF {
		att := rfchain.SignBlockHeader(res.Header, r.memberID, r.nodeKey)
		hHash := rfchain.BlockHeaderHash(res.Header)

		if isLeader {
			r.recordPendingBlock(hHash, &pendingRFBlock{
				result:           res,
				epoch:            r.c.GetEpochID(),
				blockProposeTime: b.CreateTime,
				blockCommitTime:  commitTime,
			})
			r.recordAttestation(ctx, hHash, att)
		} else {
			leader, err := r.resolver.GetLeader(r.lp.ShardID)
			if err != nil {
				return fmt.Errorf("GetLeader failed: %w", err)
			}

			w, err := message.WrapMsg(&message.RFChainHeaderSigMsg{
				Domain:      r.c.RFChainDomain(),
				Height:      res.Header.Height,
				HeaderHash:  hHash,
				Attestation: att,
			})
			if err != nil {
				return fmt.Errorf("WrapMsg RFChainHeaderSig failed: %w", err)
			}

			go r.conn.SendMsg2Dest(ctx, leader, w)
		}
	}

	if !isLeader {
		return nil
	}

	return r.deliverBlockInfo(ctx, b, res, commitTime)
}

// HandleHeaderSig merges a follower's Ed25519 header attestation and emits quorum receipts once ready.
func (r *RFChainTxBlockOp) HandleHeaderSig(ctx context.Context, sigMsg *message.RFChainHeaderSigMsg) {
	if sigMsg == nil || sigMsg.HeaderHash == "" {
		return
	}

	r.recordAttestation(ctx, sigMsg.HeaderHash, sigMsg.Attestation)
}

func (r *RFChainTxBlockOp) recordPendingBlock(hHash string, meta *pendingRFBlock) {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.pendingMeta[hHash] = meta
}

func (r *RFChainTxBlockOp) recordAttestation(ctx context.Context, hHash string, att rfchain.Attestation) {
	var emit *pendingRFBlock
	var sigs []rfchain.Attestation

	r.mu.Lock()

	if r.pendingSigs[hHash] == nil {
		r.pendingSigs[hHash] = make(map[string]rfchain.Attestation)
	}

	r.pendingSigs[hHash][att.Member] = att

	meta, hasMeta := r.pendingMeta[hHash]
	if hasMeta && !meta.emitted && len(r.pendingSigs[hHash]) >= r.quorum {
		meta.emitted = true
		emit = meta
		sigs = make([]rfchain.Attestation, 0, len(r.pendingSigs[hHash]))

		for _, s := range r.pendingSigs[hHash] {
			sigs = append(sigs, s)
		}

		delete(r.pendingMeta, hHash)
		delete(r.pendingSigs, hHash)
	}

	r.mu.Unlock()

	if emit != nil {
		r.emitReceipts(ctx, emit, sigs)
	}
}

func (r *RFChainTxBlockOp) emitReceipts(
	ctx context.Context,
	meta *pendingRFBlock,
	sigs []rfchain.Attestation,
) {
	res := meta.result

	levels, err := rfchain.BuildBlockMerkleLevels(res.Executed)
	if err != nil {
		slog.ErrorContext(ctx, "build merkle levels failed", "err", err)
		return
	}

	spv, err := r.resolver.GetSupervisor()
	if err != nil {
		slog.ErrorContext(ctx, "get supervisor failed", "err", err)
		return
	}

	rfCfg := r.c.RFChainConfig()

	for i, ex := range res.Executed {
		proof, err := rfchain.BlockProofFromLevels(res.Header, ex, uint64(i), levels)
		if err != nil {
			slog.ErrorContext(ctx, "build block proof failed", "cmd", ex.Command.ID, "err", err)
			continue
		}

		entry := rfchain.Entry{
			Network:     res.Header.Network,
			Domain:      res.Header.Domain,
			Height:      res.Header.Height,
			Previous:    res.Header.Previous,
			CommandHash: rfchain.CommandHash(ex.Command),
			StateRoot:   res.Header.StateRoot,
			Timestamp:   res.Header.Timestamp,
			Event:       ex.Event,
		}

		cert := rfchain.Certificate{
			Phase:      "final",
			Entry:      entry,
			Signatures: sigs,
			Block:      &proof,
		}

		if r.cfg.RFChain.EnableCryptoCerts {
			if err = rfchain.VerifyCertificate(*rfCfg, cert); err != nil {
				slog.ErrorContext(ctx, "local certificate self-check failed", "cmd", ex.Command.ID, "err", err)
				continue
			}
		}

		w, err := message.WrapMsg(&message.RFChainReceiptMsg{
			Certificate:      cert,
			Epoch:            meta.epoch,
			ShardID:          r.lp.ShardID,
			BlockProposeTime: meta.blockProposeTime,
			BlockCommitTime:  meta.blockCommitTime,
		})
		if err != nil {
			slog.ErrorContext(ctx, "wrap receipt failed", "cmd", ex.Command.ID, "err", err)
			continue
		}

		go r.conn.SendMsg2Dest(ctx, spv, w)
	}
}

func (r *RFChainTxBlockOp) deliverBlockInfo(
	ctx context.Context,
	b *block.Block,
	res *chain.RFChainBlockResult,
	commitTime time.Time,
) error {
	summaries := make([]message.RFChainTxSummary, 0)
	if res != nil {
		for _, ex := range res.Executed {
			s := message.RFChainTxSummary{
				ID:        ex.Event.ID,
				OpType:    ex.Command.Type,
				EventType: ex.Event.Type,
				Reason:    ex.Event.Reason,
			}

			if ex.Event.Payment != nil {
				s.IsInternal = ex.Event.Payment.Source == ex.Event.Payment.Destination
				if addr, err := rfchain.IDToAddr(ex.Event.Payment.Sender); err == nil {
					s.Sender = addr
				}

				if addr, err := rfchain.IDToAddr(ex.Event.Payment.Recipient); err == nil {
					s.Recipient = addr
				}
			}

			summaries = append(summaries, s)
		}
	}

	sent, recv := r.TrafficBytes()
	info := &message.RFChainBlockInfoMsg{
		Domain:           r.c.RFChainDomain(),
		ShardID:          r.lp.ShardID,
		Epoch:            r.c.GetEpochID(),
		BlockHeight:      b.Number,
		Txs:              summaries,
		BlockProposeTime: b.CreateTime,
		BlockCommitTime:  commitTime,
		BytesSent:        sent,
		BytesRecv:        recv,
	}

	w, err := message.WrapMsg(info)
	if err != nil {
		return fmt.Errorf("WrapMsg RFChainBlockInfo failed: %w", err)
	}

	spv, err := r.resolver.GetSupervisor()
	if err != nil {
		return fmt.Errorf("GetSupervisor failed: %w", err)
	}

	go r.conn.SendMsg2Dest(ctx, spv, w)

	return nil
}
