package chain

import (
	"encoding/json"
	"fmt"
	"log/slog"
	"math/big"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/tracing"

	"github.com/HuangLab-SYSU/block-emulator-x/config"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/core/account"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/core/transaction"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/rfchain"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/utils"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/vm"
)

// RFChainBlockResult captures the committed RF-Chain header and executed transactions for one block.
type RFChainBlockResult struct {
	BlockHeight uint64
	Header      rfchain.BlockHeader
	Previous    string
	Executed    []rfchain.ExecutedTransaction
}

func (c *Chain) initRFChain(cfg config.BlockchainCfg, lp config.LocalParams) error {
	if !cfg.IsRFChainFamily() {
		return nil
	}

	mat := rfchain.BuildClusterMaterial(cfg.SystemCfg)
	domain := rfchain.DomainName(lp.ShardID, cfg.RFChain.ManagerShardID)
	rfCfg := mat.Config

	store, err := rfchain.NewStateStore(cfg.StorageCfg.BoltCfg.FilePathDir, lp.ShardID, lp.NodeID)
	if err != nil {
		return fmt.Errorf("init rfchain state store: %w", err)
	}

	c.rfCfg = &rfCfg
	c.rfDomain = domain
	c.rfState = rfchain.NewState(rfCfg, domain)
	c.rfStore = store
	c.rfPrevHash = rfchain.GenesisPreviousHash()
	c.rfHeight = 0

	if err = c.rfStore.Save(c.rfState); err != nil {
		return fmt.Errorf("persist genesis rfchain state: %w", err)
	}

	return nil
}

// IsRFChainEnabled reports whether this chain executes RF-Chain state transitions.
func (c *Chain) IsRFChainEnabled() bool {
	return c.rfCfg != nil && c.rfState != nil
}

// RFChainConfig returns the canonical RF-Chain config for this chain (nil for legacy modes).
func (c *Chain) RFChainConfig() *rfchain.Config {
	return c.rfCfg
}

// RFChainDomain returns the RF-Chain domain string (e.g., "TS0" or "MS2").
func (c *Chain) RFChainDomain() string {
	return c.rfDomain
}

// CanApplyRFChainCmd dry-runs one command on a cloned state with blockClock without mutating the chain.
func (c *Chain) CanApplyRFChainCmd(cmd rfchain.Command, blockClock uint64) error {
	c.mux.Lock()
	defer c.mux.Unlock()

	if !c.IsRFChainEnabled() {
		return fmt.Errorf("rfchain is not enabled on this chain")
	}

	st, err := c.rfState.Clone()
	if err != nil {
		return err
	}

	if blockClock > st.Clock {
		st.Clock = blockClock
	}

	_, _, err = st.Apply(*c.rfCfg, cmd)

	return err
}

// PreviewRFChainBatch dry-runs a slice of commands sequentially and returns only valid ones.
func (c *Chain) PreviewRFChainBatch(cmds []rfchain.Command, blockClock uint64) ([]rfchain.Command, error) {
	c.mux.Lock()
	defer c.mux.Unlock()

	if !c.IsRFChainEnabled() {
		return nil, fmt.Errorf("rfchain is not enabled on this chain")
	}

	st, err := c.rfState.Clone()
	if err != nil {
		return nil, err
	}

	if blockClock > st.Clock {
		st.Clock = blockClock
	}

	valid := make([]rfchain.Command, 0, len(cmds))

	for _, cmd := range cmds {
		next, _, err := st.Apply(*c.rfCfg, cmd)
		if err != nil {
			slog.Warn("rfchain preview skipped cmd",
				"domain", c.rfDomain, "id", cmd.ID, "type", cmd.Type, "err", err)
			continue
		}

		st = next
		valid = append(valid, cmd)
	}

	return valid, nil
}

// GetLastRFChainResult returns the RF-Chain execution result for the given block number, if present.
func (c *Chain) GetLastRFChainResult(blockNumber uint64) (*RFChainBlockResult, bool) {
	c.mux.Lock()
	defer c.mux.Unlock()

	res, ok := c.rfResults[blockNumber]
	return res, ok
}

// RFChainSnapshot returns the node's durable RF-Chain state JSON, root, and height.
func (c *Chain) RFChainSnapshot() (string, uint64, string, []byte, error) {
	c.mux.Lock()
	defer c.mux.Unlock()

	if !c.IsRFChainEnabled() {
		return "", 0, "", nil, fmt.Errorf("rfchain is not enabled")
	}

	raw, err := json.Marshal(c.rfState)
	if err != nil {
		return "", 0, "", nil, err
	}

	return c.rfDomain, c.rfHeight, c.rfState.Root(), raw, nil
}

func (c *Chain) applyRFChainTxs(
	v *vm.Executor,
	txs []transaction.Transaction,
	blockTimeUnixMS uint64,
	baseState *rfchain.State,
) (*rfchain.State, []rfchain.ExecutedTransaction, error) {
	next, err := baseState.Clone()
	if err != nil {
		return nil, nil, fmt.Errorf("clone rfchain state: %w", err)
	}

	if blockTimeUnixMS > next.Clock {
		next.Clock = blockTimeUnixMS
	}

	executed := make([]rfchain.ExecutedTransaction, 0, len(txs))

	for _, tx := range txs {
		if tx.TxType() != transaction.RFChainTxType {
			continue
		}

		var cmd rfchain.Command
		if err = json.Unmarshal(tx.PayloadJSON, &cmd); err != nil {
			return nil, nil, fmt.Errorf("decode rfchain command: %w", err)
		}

		updated, ev, err := next.Apply(*c.rfCfg, cmd)
		if err != nil {
			return nil, nil, fmt.Errorf("apply rfchain op %s (%s): %w", cmd.Type, cmd.ID, err)
		}

		next = updated
		executed = append(executed, rfchain.ExecutedTransaction{Command: cmd, Event: ev})
	}

	// Mirror authoritative RF-Chain balances into geth StateDB so MPT StateRoot stays real.
	for id, balStr := range next.Accounts {
		addr, err := rfchain.IDToAddr(id)
		if err != nil {
			continue
		}

		bal, ok := new(big.Int).SetString(balStr, 10)
		if !ok {
			continue
		}

		uVal, err := utils.BigToUInt256(bal)
		if err != nil {
			continue
		}

		v.StateDB().SetBalance(common.Address(addr), uVal, tracing.BalanceChangeReason(stateReasonTransaction))
		v.StateDB().SetNonce(common.Address(addr), next.Nonces[id], tracing.NonceChangeReason(stateReasonTransaction))
	}

	return next, executed, nil
}

func (c *Chain) rfAccountState(addr account.Address, loc uint64) *account.State {
	id := rfchain.AddrToID(addr)
	bal := big.NewInt(0)

	if balStr, ok := c.rfState.Accounts[id]; ok {
		if parsed, valid := new(big.Int).SetString(balStr, 10); valid {
			bal = parsed
		}
	}

	return &account.State{
		Address:       addr,
		Nonce:         c.rfState.Nonces[id],
		Balance:       bal,
		ShardLocation: loc,
	}
}
