package outsideop

import (
	"bytes"
	"context"
	"encoding/gob"
	"encoding/json"
	"fmt"
	"log/slog"
	"math/big"
	"time"

	"github.com/HuangLab-SYSU/block-emulator-x/config"
	"github.com/HuangLab-SYSU/block-emulator-x/consensus/pbft/insideop/txblockop"
	"github.com/HuangLab-SYSU/block-emulator-x/consensus/pbft/migration"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/core/transaction"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/core/txpool"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/message"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/network"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/network/rpcserver"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/nodetopo"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/rfchain"
)

// RFChainOutsideOp handles RF-Chain commands, header attestations, snapshot audits,
// and (when dynamic CLPA is enabled) account migration messages.
type RFChainOutsideOp struct {
	txPool   txpool.TxPool
	amm      *migration.AccMigrateMetadata
	rfOp     *txblockop.RFChainTxBlockOp
	conn     *network.ConnHandler
	resolver nodetopo.NodeMapper
	lp       config.LocalParams
}

func NewRFChainOutsideOp(
	txPool txpool.TxPool,
	amm *migration.AccMigrateMetadata,
	rfOp *txblockop.RFChainTxBlockOp,
	conn *network.ConnHandler,
	resolver nodetopo.NodeMapper,
	lp config.LocalParams,
) *RFChainOutsideOp {
	return &RFChainOutsideOp{
		txPool:   txPool,
		amm:      amm,
		rfOp:     rfOp,
		conn:     conn,
		resolver: resolver,
		lp:       lp,
	}
}

func (o *RFChainOutsideOp) HandleMsgOutsideShard(ctx context.Context, msg *rpcserver.WrappedMsg) error {
	switch msg.GetMsgType() {
	case message.ReceiveTxsMessageType:
		var rt message.ReceiveTxsMsg
		if err := gob.NewDecoder(bytes.NewReader(msg.GetPayload())).Decode(&rt); err != nil {
			return fmt.Errorf("decode ReceiveTxs msg failed: %w", err)
		}

		return o.txPool.AddTxs(rt.Txs)

	case message.RFChainCmdMessageType:
		var cm message.RFChainCmdMsg
		if err := gob.NewDecoder(bytes.NewReader(msg.GetPayload())).Decode(&cm); err != nil {
			return fmt.Errorf("decode RFChainCmd msg failed: %w", err)
		}

		txs := make([]transaction.Transaction, 0, len(cm.Commands))
		for _, cmd := range cm.Commands {
			raw, err := json.Marshal(cmd)
			if err != nil {
				return fmt.Errorf("marshal rfchain cmd %s: %w", cmd.ID, err)
			}

			tx := transaction.NewTransaction(
				[20]byte{}, [20]byte{}, big.NewInt(0), big.NewInt(0), 0, time.Now(),
			)
			tx.RFChainTxOpt = transaction.RFChainTxOpt{
				RFChainOp:   rfchain.OpCode(cmd.Type),
				PayloadJSON: raw,
				OriginalID:  []byte(cmd.ID),
			}
			txs = append(txs, *tx)
		}

		return o.txPool.AddTxs(txs)

	case message.RFChainHeaderSigMessageType:
		var sm message.RFChainHeaderSigMsg
		if err := gob.NewDecoder(bytes.NewReader(msg.GetPayload())).Decode(&sm); err != nil {
			return fmt.Errorf("decode RFChainHeaderSig msg failed: %w", err)
		}

		if o.rfOp != nil {
			o.rfOp.HandleHeaderSig(ctx, &sm)
		}

		return nil

	case message.RFChainSnapshotReqMessageType:
		var req message.RFChainSnapshotReqMsg
		if err := gob.NewDecoder(bytes.NewReader(msg.GetPayload())).Decode(&req); err != nil {
			return fmt.Errorf("decode RFChainSnapshotReq msg failed: %w", err)
		}

		if o.rfOp == nil {
			return nil
		}

		domain, height, root, raw, err := o.rfOp.Chain().RFChainSnapshot()
		if err != nil {
			return fmt.Errorf("rfchain snapshot failed: %w", err)
		}

		sent, recv := o.rfOp.TrafficBytes()
		resp := &message.RFChainSnapshotRespMsg{
			RequestID: req.RequestID,
			ShardID:   o.lp.ShardID,
			NodeID:    o.lp.NodeID,
			Domain:    domain,
			Height:    height,
			StateRoot: root,
			StateJSON: raw,
			BytesSent: sent,
			BytesRecv: recv,
		}

		w, err := message.WrapMsg(resp)
		if err != nil {
			return fmt.Errorf("wrap RFChainSnapshotResp failed: %w", err)
		}

		spv, err := o.resolver.GetSupervisor()
		if err != nil {
			return fmt.Errorf("GetSupervisor failed: %w", err)
		}

		go o.conn.SendMsg2Dest(ctx, spv, w)

		return nil

	case message.CLPARepartitionStartMessageType:
		if o.amm == nil {
			slog.WarnContext(ctx, "ignore CLPARepartitionStart on non-dynamic shard")
			return nil
		}

		var cr message.CLPARepartitionStartMsg
		if err := gob.NewDecoder(bytes.NewReader(msg.GetPayload())).Decode(&cr); err != nil {
			return fmt.Errorf("decode CLPARepartitionStart msg failed: %w", err)
		}

		return o.amm.UpdateByRepartitionStartMsg(&cr)

	case message.AccountMigrationMessageType:
		if o.amm == nil {
			slog.WarnContext(ctx, "ignore AccountMigration on non-dynamic shard")
			return nil
		}

		var aat message.AccountMigrationMsg
		if err := gob.NewDecoder(bytes.NewReader(msg.GetPayload())).Decode(&aat); err != nil {
			return fmt.Errorf("decode AccountMigrationMsg failed: %w", err)
		}

		return o.amm.CollectStatesByMsg(&aat)

	default:
		return fmt.Errorf("unknown msg type: %s", msg.GetMsgType())
	}
}
