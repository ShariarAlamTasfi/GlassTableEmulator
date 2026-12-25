package insideop

import (
	"context"
	"fmt"

	"github.com/HuangLab-SYSU/block-emulator-x/config"
	"github.com/HuangLab-SYSU/block-emulator-x/consensus/pbft/insideop/txblockop"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/chain"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/core/txpool"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/message"
)

// RFChainManagerOp implements ShardInsideOp for the dedicated PBFT Manager Shard (MS).
type RFChainManagerOp struct {
	bc     *chain.Chain
	txPool txpool.TxPool
	tbo    txblockop.TxBlockOp
	cfg    config.ConsensusNodeCfg
}

func NewRFChainManagerOp(
	bc *chain.Chain,
	txPool txpool.TxPool,
	tbo txblockop.TxBlockOp,
	cfg config.ConsensusNodeCfg,
) *RFChainManagerOp {
	return &RFChainManagerOp{
		bc:     bc,
		txPool: txPool,
		tbo:    tbo,
		cfg:    cfg,
	}
}

func (m *RFChainManagerOp) BuildProposal(ctx context.Context) (*message.Proposal, error) {
	txs, err := m.txPool.PackTxs(int(m.cfg.BlockSizeLimit))
	if err != nil {
		return nil, fmt.Errorf("manager txpool PackTxs: %w", err)
	}

	if len(txs) == 0 {
		return nil, nil
	}

	return m.tbo.BuildTxBlockProposal(ctx, txs)
}

func (m *RFChainManagerOp) ValidateProposal(ctx context.Context, p *message.Proposal) error {
	if p == nil || p.Block == nil {
		return fmt.Errorf("nil manager proposal")
	}

	return m.bc.ValidateBlock(ctx, p.Block)
}

func (m *RFChainManagerOp) ProposalCommitAndDeliver(ctx context.Context, isLeader bool, p *message.Proposal) error {
	if p == nil || p.Block == nil {
		return fmt.Errorf("nil manager proposal")
	}

	return m.tbo.BlockCommitAndDeliver(ctx, isLeader, p.Block)
}
