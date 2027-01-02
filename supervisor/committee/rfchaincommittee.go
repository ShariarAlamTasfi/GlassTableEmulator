package committee

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/binary"
	"encoding/gob"
	"encoding/json"
	"fmt"
	"log/slog"
	"math/big"
	"math/rand"
	"sort"
	"time"

	"github.com/HuangLab-SYSU/block-emulator-x/config"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/core/account"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/message"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/network"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/network/rpcserver"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/nodetopo"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/partition"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/rfchain"
	"github.com/HuangLab-SYSU/block-emulator-x/supervisor/measure/rfchainstats"
	"github.com/HuangLab-SYSU/block-emulator-x/supervisor/txsource"
)

type rfBrokerView struct {
	id         string
	deposit    *big.Int
	held       *big.Int
	reputation int64
	key        ed25519.PrivateKey
}

type rfPaymentState struct {
	terms         rfchain.PaymentTerms
	stage         string
	faultMode     string
	startedAt     time.Time
	deadlineMS    uint64
	epoch         int64
	reservedCert  *rfchain.Certificate
	sourceCert    *rfchain.Certificate
	armedCert     *rfchain.Certificate
	closedCert    *rfchain.Certificate
	paidCert      *rfchain.Certificate
	compAuthCert  *rfchain.Certificate
	deliveredCert *rfchain.Certificate
	rollbackCert  *rfchain.Certificate
	closeSentAt   time.Time
}

type rfQueuedTx struct {
	id        string
	sender    account.Address
	recipient account.Address
	value     string
}

type rfSnapshotEntry struct {
	shardID   int64
	nodeID    int64
	domain    string
	height    uint64
	stateRoot string
	stateJSON []byte
	bytesSent uint64
	bytesRecv uint64
}

// RFChainCommittee drives the full RF-Chain protocol (NM / MM / RF-Chain × Static / CLPA)
// over BlockEmulator-X's gRPC/libp2p network with key-isolated broker signers.
type RFChainCommittee struct {
	conn  *network.ConnHandler
	r     nodetopo.NodeMapper
	cfg   config.SupervisorCfg
	mat   *rfchain.ClusterMaterial
	stats *rfchainstats.RFChainStats

	txSource    txsource.TxSource
	unsentTxNum int64
	txQueue     []rfQueuedTx
	txSeq       uint64
	rng         *rand.Rand

	partitionRunner
	brokerSet map[account.Address]bool

	phase            string // "boot", "funding", "registering", "running", "auditing", "done"
	bootTicks        int
	fundedBrokers    map[string]rfchain.Certificate
	registeredCount  int
	brokers          map[string]*rfBrokerView
	nonces           map[string]uint64
	senderBusy       map[string]bool
	activePayments   map[string]*rfPaymentState
	activeTransfers  map[string]rfPaymentState
	snapshots        map[string]rfSnapshotEntry
	auditSentAt      time.Time
	expectedTotal    *big.Int
	mode             string
	dynamic          bool
	lastTrafficByKey map[string][2]uint64
	faultBrokerIDs     map[string]bool
	lastEpochCheck     time.Time
	msReservePending   int
	msRepChangePending int
	deferredMSMutates  []rfchain.Command
}

func NewRFChainCommittee(
	conn *network.ConnHandler,
	r nodetopo.NodeMapper,
	cfg config.SupervisorCfg,
	stats *rfchainstats.RFChainStats,
) (*RFChainCommittee, error) {
	ts, err := txsource.NewTxSource(cfg.TxSourceCfg)
	if err != nil {
		return nil, fmt.Errorf("NewTxSource failed: %w", err)
	}

	mat := rfchain.BuildClusterMaterial(cfg.SystemCfg)

	expected := big.NewInt(0)
	for _, balMap := range mat.Config.Genesis {
		for _, v := range balMap {
			if n, ok := new(big.Int).SetString(v, 10); ok {
				expected.Add(expected, n)
			}
		}
	}

	brokerSet := make(map[account.Address]bool, len(mat.Brokers))
	brokers := make(map[string]*rfBrokerView, len(mat.Brokers))
	faultBrokers := make(map[string]bool)

	for i, addr := range mat.Brokers {
		brokerSet[addr] = true
		id := rfchain.AddrToID(addr)
		brokers[id] = &rfBrokerView{
			id:         id,
			deposit:    big.NewInt(0),
			held:       big.NewInt(0),
			reputation: mat.Config.InitialReputation,
			key:        mat.BrokerKeys[id],
		}

		for _, fi := range cfg.RFChain.FaultBrokers {
			if fi == i {
				faultBrokers[id] = true
			}
		}
	}

	return &RFChainCommittee{
		conn: conn,
		r:    r,
		cfg:  cfg,
		mat:  mat,
		stats: stats,
		txSource: ts,
		unsentTxNum: cfg.TxNumber,
		rng: rand.New(rand.NewSource(cfg.RFChain.Seed)),
		partitionRunner: partitionRunner{
			state:           partition.NewCLPAState(clpaWeightPenalty, clpaMaxIterations, int(cfg.ShardNum)),
			lastRunTime:     time.Now(),
			epochSynced:     true,
			supervisorEpoch: 0,
			shardEpoch:      make([]int64, cfg.ShardNum),
		},
		brokerSet:        brokerSet,
		phase:            "boot",
		fundedBrokers:    make(map[string]rfchain.Certificate),
		brokers:          brokers,
		nonces:           make(map[string]uint64),
		senderBusy:       make(map[string]bool),
		activePayments:   make(map[string]*rfPaymentState),
		activeTransfers:  make(map[string]rfPaymentState),
		snapshots:        make(map[string]rfSnapshotEntry),
		expectedTotal:    expected,
		mode:             cfg.RFChainMode(),
		dynamic:          cfg.IsDynamicRFChain(),
		lastTrafficByKey: make(map[string][2]uint64),
		faultBrokerIDs:   faultBrokers,
		lastEpochCheck:   time.Now(),
	}, nil
}

func (c *RFChainCommittee) ShouldStop() bool {
	return c.phase == "done"
}

func (c *RFChainCommittee) SendTxsAndConsensus(ctx context.Context) error {
	switch c.phase {
	case "boot":
		c.bootTicks++
		needTicks := max(15, int(c.cfg.ShardNum)*4)
		if c.bootTicks < needTicks {
			return nil
		}

		return c.startBrokerFunding(ctx)

	case "funding", "registering":
		return nil

	case "running":
		c.pollWithholdTimeouts(ctx)
		if err := c.flushDeferredMSMutates(ctx); err != nil {
			return err
		}

		if c.dynamic {
			if !c.CheckEpochSyncAndMark() {
				return nil
			}

			if c.cfg.EpochDuration > 0 &&
				time.Since(c.partitionRunner.lastRunTime).Seconds() > float64(c.cfg.EpochDuration) &&
				len(c.activePayments) == 0 && len(c.activeTransfers) == 0 {
				return c.repartition(ctx)
			}
		}

		if err := c.fillQueue(); err != nil {
			return err
		}

		if err := c.dispatchWave(ctx); err != nil {
			return err
		}

		if c.unsentTxNum <= 0 && len(c.txQueue) == 0 && len(c.activePayments) == 0 && len(c.activeTransfers) == 0 {
			return c.startAudit(ctx)
		}

	case "auditing":
		if time.Since(c.auditSentAt) > 10*time.Second {
			c.finalizeAudit()
		}
	}

	return nil
}

func (c *RFChainCommittee) HandleMsg(ctx context.Context, msg *rpcserver.WrappedMsg) error {
	switch msg.GetMsgType() {
	case message.RFChainBlockInfoMessageType:
		var info message.RFChainBlockInfoMsg
		if err := gob.NewDecoder(bytes.NewReader(msg.GetPayload())).Decode(&info); err != nil {
			return fmt.Errorf("decode RFChainBlockInfoMsg: %w", err)
		}

		c.handleBlockInfo(&info)

	case message.RFChainReceiptMessageType:
		var rec message.RFChainReceiptMsg
		if err := gob.NewDecoder(bytes.NewReader(msg.GetPayload())).Decode(&rec); err != nil {
			return fmt.Errorf("decode RFChainReceiptMsg: %w", err)
		}

		return c.handleReceipt(ctx, &rec)

	case message.RFChainSnapshotRespMessageType:
		var resp message.RFChainSnapshotRespMsg
		if err := gob.NewDecoder(bytes.NewReader(msg.GetPayload())).Decode(&resp); err != nil {
			return fmt.Errorf("decode RFChainSnapshotRespMsg: %w", err)
		}

		c.handleSnapshot(&resp)
	}

	return nil
}

func (c *RFChainCommittee) startBrokerFunding(ctx context.Context) error {
	ts0 := rfchain.DomainName(0, c.cfg.RFChain.ManagerShardID)
	dep, err := rfchain.DepositFor(
		c.cfg.RFChain.BrokerLiquid,
		c.mat.Config.InitialReputation,
		c.mat.Config.MaximumReputation,
		0,
	)
	if err != nil {
		return fmt.Errorf("compute broker deposit: %w", err)
	}

	cmds := make([]rfchain.Command, 0, len(c.mat.Brokers))
	for i, addr := range c.mat.Brokers {
		id := rfchain.AddrToID(addr)
		cmd := rfchain.Command{
			Type:     rfchain.OpFund,
			ID:       fmt.Sprintf("fund-%d", i),
			Actor:    id,
			BrokerID: id,
			Liquid:   c.cfg.RFChain.BrokerLiquid,
			Value:    dep,
			Gamma:    0,
		}
		rfchain.SignCommand(&cmd, c.brokers[id].key)
		cmds = append(cmds, cmd)
	}

	slog.InfoContext(ctx, "rfchain funding brokers", "count", len(cmds), "domain", ts0, "deposit", dep)
	c.phase = "funding"

	return c.sendCmdsToShard(ctx, 0, cmds)
}

func (c *RFChainCommittee) handleBlockInfo(info *message.RFChainBlockInfoMsg) {
	if info.ShardID >= 0 && info.ShardID < c.cfg.ShardNum {
		c.shardEpoch[info.ShardID] = max(c.shardEpoch[info.ShardID], info.Epoch)
	}

	key := fmt.Sprintf("%d", info.ShardID)
	c.lastTrafficByKey[key] = [2]uint64{info.BytesSent, info.BytesRecv}

	if !c.dynamic || info.ShardID >= c.cfg.ShardNum || info.Epoch != c.supervisorEpoch {
		return
	}

	for _, tx := range info.Txs {
		if tx.EventType == "transferred" || tx.EventType == "paid" || tx.EventType == "compensated" {
			if !c.brokerSet[tx.Sender] && !c.brokerSet[tx.Recipient] && tx.Sender != tx.Recipient {
				c.state.AddEdge(partition.Vertex{Addr: tx.Sender}, partition.Vertex{Addr: tx.Recipient})
			}
		}
	}
}

func (c *RFChainCommittee) handleReceipt(ctx context.Context, rec *message.RFChainReceiptMsg) error {
	cert := rec.Certificate
	if c.cfg.RFChain.EnableCryptoCerts {
		if err := rfchain.VerifyCertificate(c.mat.Config, cert); err != nil {
			return fmt.Errorf("invalid receipt cert %s (%s): %w", cert.Entry.Event.ID, cert.Entry.Event.Type, err)
		}
	}

	ev := cert.Entry.Event

	switch ev.Type {
	case "funded":
		c.fundedBrokers[ev.BrokerID] = cert
		if dep, ok := new(big.Int).SetString(ev.Value, 10); ok {
			c.brokers[ev.BrokerID].deposit = dep
		}

		if len(c.fundedBrokers) == len(c.mat.Brokers) && c.phase == "funding" {
			c.phase = "registering"
			cmds := make([]rfchain.Command, 0, len(c.mat.Brokers))

			for i, addr := range c.mat.Brokers {
				id := rfchain.AddrToID(addr)
				cmd := rfchain.Command{
					Type:     rfchain.OpRegister,
					ID:       fmt.Sprintf("reg-%d", i),
					Actor:    id,
					BrokerID: id,
					Proofs:   []rfchain.Certificate{c.fundedBrokers[id]},
				}
				rfchain.SignCommand(&cmd, c.brokers[id].key)
				cmds = append(cmds, cmd)
			}

			slog.InfoContext(ctx, "rfchain registering brokers on manager shard", "count", len(cmds))

			return c.sendCmdsToManager(ctx, cmds)
		}

	case "registered":
		c.registeredCount++
		if c.registeredCount == len(c.mat.Brokers) && c.phase == "registering" {
			slog.InfoContext(ctx, "rfchain cluster ready, starting workload",
				"mode", c.mode, "dynamic", c.dynamic, "txs", c.unsentTxNum)
			c.partitionRunner.lastRunTime = time.Now()
			c.stats.MarkWorkloadStart()
			c.phase = "running"
		}

	case "transferred":
		ps, ok := c.activeTransfers[ev.ID]
		if !ok {
			return nil
		}

		delete(c.activeTransfers, ev.ID)
		delete(c.senderBusy, ps.terms.Sender)
		c.nonces[ps.terms.Sender] = ps.terms.Nonce + 1
		c.stats.RecordOutcome(rfchainstats.TxOutcome{
			ID:         ev.ID,
			Kind:       "inner",
			CrossShard: false,
			Source:     ps.terms.Source,
			Dest:       ps.terms.Destination,
			Value:      ps.terms.Value,
			Latency:    time.Since(ps.startedAt),
			Epoch:      ps.epoch,
		})

	case "unavailable":
		ps, ok := c.activePayments[ev.ID]
		if !ok {
			return nil
		}

		delete(c.activePayments, ev.ID)
		delete(c.senderBusy, ps.terms.Sender)
		c.stats.RecordOutcome(rfchainstats.TxOutcome{
			ID:         ev.ID,
			Kind:       "unavailable",
			CrossShard: true,
			Source:     ps.terms.Source,
			Dest:       ps.terms.Destination,
			Value:      ps.terms.Value,
			Latency:    time.Since(ps.startedAt),
			Epoch:      ps.epoch,
		})

	case "reserved":
		if c.msReservePending > 0 {
			c.msReservePending--
		}

		ps, ok := c.activePayments[ev.ID]
		if !ok {
			return c.flushDeferredMSMutates(ctx)
		}

		cp := cert
		ps.reservedCert = &cp
		ps.stage = "reserved"

		cmd := rfchain.Command{
			Type:    rfchain.OpSourcePay,
			ID:      ps.terms.ID + "-srcpay",
			Actor:   ps.terms.Sender,
			Payment: &ps.terms,
			Proofs:  []rfchain.Certificate{cp},
		}
		rfchain.SignCommand(&cmd, c.mat.AccountKeys[ps.terms.Sender])
		rfchain.SignBrokerCommand(&cmd, c.brokers[ps.terms.Broker].key)

		if err := c.sendCmdsToShard(ctx, c.shardIDFromDomain(ps.terms.Source), []rfchain.Command{cmd}); err != nil {
			return err
		}

		return c.flushDeferredMSMutates(ctx)

	case "source_paid":
		ps, ok := c.activePayments[ev.ID]
		if !ok {
			return nil
		}

		cp := cert
		ps.sourceCert = &cp
		ps.stage = "source_paid"

		cmd := rfchain.Command{
			Type:    rfchain.OpArm,
			ID:      ps.terms.ID + "-arm",
			Payment: &ps.terms,
			Proofs:  []rfchain.Certificate{cp},
		}

		return c.sendCmdsToShard(ctx, c.shardIDFromDomain(ps.terms.Destination), []rfchain.Command{cmd})

	case "armed":
		ps, ok := c.activePayments[ev.ID]
		if !ok {
			return nil
		}

		cp := cert
		ps.armedCert = &cp
		ps.deadlineMS = ev.Deadline
		ps.stage = "armed"

		if ps.faultMode == "withhold" {
			return nil
		}

		att := &rfchain.Attempt{Recipient: ps.terms.Recipient, Value: ps.terms.Value}
		switch ps.faultMode {
		case "wrong_receiver":
			att.Recipient = ps.terms.Sender
		case "wrong_value":
			v, _ := new(big.Int).SetString(ps.terms.Value, 10)
			att.Value = new(big.Int).Add(v, big.NewInt(1)).String()
		}

		cmd := rfchain.Command{
			Type:    rfchain.OpAttempt,
			ID:      ps.terms.ID + "-attempt",
			Actor:   ps.terms.Broker,
			Payment: &ps.terms,
			Attempt: att,
		}
		rfchain.SignCommand(&cmd, c.brokers[ps.terms.Broker].key)

		return c.sendCmdsToShard(ctx, c.shardIDFromDomain(ps.terms.Destination), []rfchain.Command{cmd})

	case "paid":
		ps, ok := c.activePayments[ev.ID]
		if !ok {
			return nil
		}

		cp := cert
		ps.paidCert = &cp
		ps.stage = "paid"

		cmd := rfchain.Command{
			Type:    rfchain.OpFinish,
			ID:      ps.terms.ID + "-finish",
			Payment: &ps.terms,
			Proofs:  []rfchain.Certificate{cp},
		}

		return c.enqueueMSRepMutate(ctx, cmd)

	case "closed":
		ps, ok := c.activePayments[ev.ID]
		if !ok {
			return nil
		}

		cp := cert
		ps.closedCert = &cp
		ps.stage = "closed"

		if c.mode == config.RFChainModeMM {
			cmd := rfchain.Command{
				Type:    rfchain.OpSourceRollback,
				ID:      ps.terms.ID + "-rollback",
				Payment: &ps.terms,
				Proofs:  []rfchain.Certificate{*ps.sourceCert, cp},
			}

			return c.sendCmdsToShard(ctx, c.shardIDFromDomain(ps.terms.Source), []rfchain.Command{cmd})
		}

		cmd := rfchain.Command{
			Type:    rfchain.OpCompensate,
			ID:      ps.terms.ID + "-comp",
			Payment: &ps.terms,
			Proofs:  []rfchain.Certificate{*ps.sourceCert, cp},
		}

		return c.enqueueMSRepMutate(ctx, cmd)

	case "compensation_authorized":
		if c.msRepChangePending > 0 {
			c.msRepChangePending--
		}

		ps, ok := c.activePayments[ev.ID]
		if !ok {
			return nil
		}

		cp := cert
		ps.compAuthCert = &cp
		ps.stage = "comp_auth"
		c.releaseBrokerHold(ps.terms.Broker, ps.terms.Value, true)
		c.brokers[ps.terms.Broker].reputation = max(0, c.brokers[ps.terms.Broker].reputation-c.mat.Config.Penalty)

		cmd := rfchain.Command{
			Type:    rfchain.OpDeliver,
			ID:      ps.terms.ID + "-deliver",
			Payment: &ps.terms,
			Proofs:  []rfchain.Certificate{cp},
		}

		return c.sendCmdsToShard(ctx, c.shardIDFromDomain(ps.terms.Destination), []rfchain.Command{cmd})

	case "compensated":
		ps, ok := c.activePayments[ev.ID]
		if !ok {
			return nil
		}

		cp := cert
		ps.deliveredCert = &cp
		ps.stage = "compensated"

		cmd := rfchain.Command{
			Type:    rfchain.OpAck,
			ID:      ps.terms.ID + "-ack",
			Payment: &ps.terms,
			Proofs:  []rfchain.Certificate{cp},
		}

		return c.sendCmdsToManager(ctx, []rfchain.Command{cmd})

	case "source_rolled_back":
		ps, ok := c.activePayments[ev.ID]
		if !ok {
			return nil
		}

		cp := cert
		ps.rollbackCert = &cp
		ps.stage = "source_rolled_back"

		cmd := rfchain.Command{
			Type:    rfchain.OpCancel,
			ID:      ps.terms.ID + "-cancel",
			Payment: &ps.terms,
			Proofs:  []rfchain.Certificate{cp},
		}

		return c.enqueueMSRepMutate(ctx, cmd)

	case "finished":
		if c.msRepChangePending > 0 {
			c.msRepChangePending--
		}

		ps, ok := c.activePayments[ev.ID]
		if !ok {
			return nil
		}

		c.releaseBrokerHold(ps.terms.Broker, ps.terms.Value, false)
		c.brokers[ps.terms.Broker].reputation += c.mat.Config.Reward
		c.finishPayment(ps, "ordinary", "")

	case "acked":
		ps, ok := c.activePayments[ev.ID]
		if !ok {
			return nil
		}

		reason := ""
		if ps.closedCert != nil {
			reason = ps.closedCert.Entry.Event.Reason
		}

		c.finishPayment(ps, "compensated", reason)

	case "cancelled":
		if c.msRepChangePending > 0 {
			c.msRepChangePending--
		}

		ps, ok := c.activePayments[ev.ID]
		if !ok {
			return nil
		}

		if ps.rollbackCert != nil {
			c.releaseBrokerHold(ps.terms.Broker, ps.terms.Value, false)
			c.brokers[ps.terms.Broker].reputation = max(0, c.brokers[ps.terms.Broker].reputation-c.mat.Config.Penalty)
			c.finishPayment(ps, "rolled_back", ps.rollbackCert.Entry.Event.Reason)
		} else {
			c.releaseBrokerHold(ps.terms.Broker, ps.terms.Value, false)
			c.finishPayment(ps, "cancelled", ev.Reason)
		}
	}

	return nil
}

func (c *RFChainCommittee) finishPayment(ps *rfPaymentState, kind, reason string) {
	delete(c.activePayments, ps.terms.ID)
	delete(c.senderBusy, ps.terms.Sender)
	c.nonces[ps.terms.Sender] = ps.terms.Nonce + 1
	c.stats.RecordOutcome(rfchainstats.TxOutcome{
		ID:         ps.terms.ID,
		Kind:       kind,
		FaultMode:  ps.faultMode,
		Reason:     reason,
		CrossShard: true,
		Source:     ps.terms.Source,
		Dest:       ps.terms.Destination,
		Broker:     ps.terms.Broker,
		Value:      ps.terms.Value,
		Latency:    time.Since(ps.startedAt),
		Epoch:      ps.epoch,
	})
}

func (c *RFChainCommittee) releaseBrokerHold(brokerID, valStr string, slash bool) {
	b := c.brokers[brokerID]
	if b == nil {
		return
	}

	v, ok := new(big.Int).SetString(valStr, 10)
	if !ok {
		return
	}

	b.held.Sub(b.held, v)
	if b.held.Sign() < 0 {
		b.held.SetInt64(0)
	}

	if slash {
		b.deposit.Sub(b.deposit, v)
		if b.deposit.Sign() < 0 {
			b.deposit.SetInt64(0)
		}
	}
}

func (c *RFChainCommittee) pollWithholdTimeouts(ctx context.Context) {
	nowMS := uint64(max(0, time.Now().UnixMilli()))
	for _, ps := range c.activePayments {
		if ps.stage == "armed" && ps.faultMode == "withhold" &&
			ps.deadlineMS > 0 && nowMS >= ps.deadlineMS+300 &&
			time.Since(ps.closeSentAt) >= 1500*time.Millisecond {
			ps.closeSentAt = time.Now()
			cmd := rfchain.Command{
				Type:    rfchain.OpClose,
				ID:      ps.terms.ID + "-close",
				Payment: &ps.terms,
			}
			_ = c.sendCmdsToShard(ctx, c.shardIDFromDomain(ps.terms.Destination), []rfchain.Command{cmd})
		}
	}
}

func (c *RFChainCommittee) fillQueue() error {
	if c.unsentTxNum <= 0 || len(c.txQueue) >= c.cfg.RFChain.WaveConcurrency*2 {
		return nil
	}

	want := min(c.unsentTxNum, int64(c.cfg.RFChain.WaveConcurrency*2))
	txs, err := c.txSource.ReadTxs(want)
	if err != nil {
		return fmt.Errorf("read txs: %w", err)
	}

	for _, tx := range txs {
		sAddr := c.mapToClusterAccount(tx.Sender)
		rAddr := c.mapToClusterAccount(tx.Recipient)
		if sAddr == rAddr {
			rAddr = c.pickAlternateAccount(sAddr)
		}

		val := tx.Value
		if val == nil || val.Sign() <= 0 {
			val = big.NewInt(1)
		}

		c.txSeq++
		c.txQueue = append(c.txQueue, rfQueuedTx{
			id:        fmt.Sprintf("tx-%06d", c.txSeq),
			sender:    sAddr,
			recipient: rAddr,
			value:     val.String(),
		})
	}

	c.unsentTxNum -= int64(len(txs))

	return nil
}

func (c *RFChainCommittee) enqueueMSRepMutate(ctx context.Context, cmd rfchain.Command) error {
	c.deferredMSMutates = append(c.deferredMSMutates, cmd)
	return c.flushDeferredMSMutates(ctx)
}

func (c *RFChainCommittee) flushDeferredMSMutates(ctx context.Context) error {
	if len(c.deferredMSMutates) == 0 || c.msReservePending > 0 {
		return nil
	}

	batch := c.deferredMSMutates
	c.deferredMSMutates = nil
	c.msRepChangePending += len(batch)

	return c.sendCmdsToManager(ctx, batch)
}

func (c *RFChainCommittee) dispatchWave(ctx context.Context) error {
	remaining := make([]rfQueuedTx, 0, len(c.txQueue))
	shardBatches := make(map[int64][]rfchain.Command)
	mgrBatch := make([]rfchain.Command, 0)

	for _, qt := range c.txQueue {
		if len(c.activePayments)+len(c.activeTransfers) >= c.cfg.RFChain.WaveConcurrency {
			remaining = append(remaining, qt)
			continue
		}

		senderID := rfchain.AddrToID(qt.sender)
		if c.senderBusy[senderID] {
			remaining = append(remaining, qt)
			continue
		}

		recID := rfchain.AddrToID(qt.recipient)
		srcShard := c.accountShard(qt.sender)
		dstShard := c.accountShard(qt.recipient)
		srcDom := rfchain.DomainName(srcShard, c.cfg.RFChain.ManagerShardID)
		dstDom := rfchain.DomainName(dstShard, c.cfg.RFChain.ManagerShardID)
		nonce := c.nonces[senderID]

		if srcShard == dstShard {
			c.senderBusy[senderID] = true
			terms := rfchain.PaymentTerms{
				ID:          qt.id,
				Source:      srcDom,
				Destination: dstDom,
				Sender:      senderID,
				Recipient:   recID,
				Value:       qt.value,
				Nonce:       nonce,
			}
			c.activeTransfers[qt.id] = rfPaymentState{
				terms:     terms,
				stage:     "transfer",
				startedAt: time.Now(),
				epoch:     c.supervisorEpoch,
			}
			cmd := rfchain.Command{
				Type:    rfchain.OpTransfer,
				ID:      qt.id,
				Actor:   senderID,
				Payment: &terms,
			}
			rfchain.SignCommand(&cmd, c.mat.AccountKeys[senderID])
			shardBatches[srcShard] = append(shardBatches[srcShard], cmd)

			continue
		}

		// Pause new cross-shard reservations while broker reputation mutations are settling on MS
		// so supervisor broker selection never drifts from MS committed policy.
		if c.msRepChangePending > 0 || len(c.deferredMSMutates) > 0 {
			remaining = append(remaining, qt)
			continue
		}

		c.senderBusy[senderID] = true
		brokerID := c.selectEligibleBroker(qt.value)
		if brokerID == "" {
			terms := rfchain.PaymentTerms{
				ID:          qt.id,
				Source:      srcDom,
				Destination: dstDom,
				Sender:      senderID,
				Recipient:   recID,
				Value:       qt.value,
				Nonce:       nonce,
			}
			c.activePayments[qt.id] = &rfPaymentState{
				terms:     terms,
				stage:     "unavailable",
				startedAt: time.Now(),
				epoch:     c.supervisorEpoch,
			}
			cmd := rfchain.Command{
				Type:    rfchain.OpUnavailable,
				ID:      qt.id,
				Actor:   senderID,
				Payment: &terms,
			}
			rfchain.SignCommand(&cmd, c.mat.AccountKeys[senderID])
			mgrBatch = append(mgrBatch, cmd)

			continue
		}

		v, _ := new(big.Int).SetString(qt.value, 10)
		c.brokers[brokerID].held.Add(c.brokers[brokerID].held, v)

		terms := rfchain.PaymentTerms{
			ID:          qt.id,
			Source:      srcDom,
			Destination: dstDom,
			Sender:      senderID,
			Recipient:   recID,
			Broker:      brokerID,
			Value:       qt.value,
			Nonce:       nonce,
		}
		ps := &rfPaymentState{
			terms:     terms,
			stage:     "reserving",
			faultMode: c.chooseFaultMode(brokerID),
			startedAt: time.Now(),
			epoch:     c.supervisorEpoch,
		}
		c.activePayments[qt.id] = ps

		cmd := rfchain.Command{
			Type:    rfchain.OpReserve,
			ID:      qt.id,
			Actor:   senderID,
			Payment: &terms,
		}
		rfchain.SignCommand(&cmd, c.mat.AccountKeys[senderID])
		c.msReservePending++
		mgrBatch = append(mgrBatch, cmd)
	}

	c.txQueue = remaining

	for sid, batch := range shardBatches {
		if err := c.sendCmdsToShard(ctx, sid, batch); err != nil {
			return err
		}
	}

	if len(mgrBatch) > 0 {
		if err := c.sendCmdsToManager(ctx, mgrBatch); err != nil {
			return err
		}
	}

	return nil
}

func (c *RFChainCommittee) selectEligibleBroker(valStr string) string {
	v, ok := new(big.Int).SetString(valStr, 10)
	if !ok {
		return ""
	}

	ids := make([]string, 0, len(c.brokers))
	for id := range c.brokers {
		ids = append(ids, id)
	}

	sort.Strings(ids)

	selected := ""
	var bestRep int64

	for _, id := range ids {
		b := c.brokers[id]
		if b.reputation < c.mat.Config.MinimumReputation {
			continue
		}

		avail := new(big.Int).Sub(b.deposit, b.held)
		if avail.Cmp(v) < 0 {
			continue
		}

		if selected == "" || b.reputation > bestRep {
			selected = id
			bestRep = b.reputation
		}
	}

	return selected
}

func (c *RFChainCommittee) chooseFaultMode(brokerID string) string {
	if c.mode == config.RFChainModeNM || c.cfg.RFChain.FaultRate <= 0 {
		return ""
	}

	isFault := false
	if len(c.faultBrokerIDs) > 0 {
		isFault = c.faultBrokerIDs[brokerID]
	} else {
		isFault = c.rng.Intn(100) < c.cfg.RFChain.FaultRate
	}

	if !isFault {
		return ""
	}

	modes := c.cfg.RFChain.FaultModes
	if len(modes) == 0 {
		return "wrong_value"
	}

	mode := modes[c.rng.Intn(len(modes))]
	if mode == "insufficient_liquidity" {
		return "withhold"
	}

	return mode
}

func (c *RFChainCommittee) repartition(ctx context.Context) error {
	modified, _ := c.state.CLPAPartitionWithOrder(c.clpaVisitOrder(c.cfg.CLPAOrderSeed))
	// Never migrate pinned broker accounts.
	for addr := range c.brokerSet {
		delete(modified, addr)
	}

	c.supervisorEpoch++
	c.state.EraseEdges()

	cr := &message.CLPARepartitionStartMsg{
		Epoch:       c.supervisorEpoch,
		ModifiedMap: transferMapBytes2Addr(modified),
	}

	w, err := message.WrapMsg(cr)
	if err != nil {
		return err
	}

	leaders, err := c.r.GetAllLeaders()
	if err != nil {
		return err
	}

	c.conn.GroupBroadcastMessage(ctx, leaders, w)
	c.epochSynced = false
	slog.InfoContext(ctx, "rfchain CLPA repartition triggered",
		"epoch", c.supervisorEpoch, "migrated", len(modified))

	return nil
}

func (c *RFChainCommittee) startAudit(ctx context.Context) error {
	c.phase = "auditing"
	c.auditSentAt = time.Now()

	w, err := message.WrapMsg(&message.RFChainSnapshotReqMsg{RequestID: "final-audit"})
	if err != nil {
		return err
	}

	dest := make([]nodetopo.NodeInfo, 0)
	for s := int64(0); s < c.cfg.ShardNum; s++ {
		nodes, err := c.r.GetNodesInShard(s)
		if err != nil {
			return err
		}

		dest = append(dest, nodes...)
	}

	mgrNodes, err := c.r.GetManagerNodes()
	if err != nil {
		return err
	}

	dest = append(dest, mgrNodes...)
	c.conn.GroupBroadcastMessage(ctx, dest, w)
	slog.InfoContext(ctx, "rfchain requesting final snapshots for conservation audit", "nodes", len(dest))

	return nil
}

func (c *RFChainCommittee) handleSnapshot(resp *message.RFChainSnapshotRespMsg) {
	key := fmt.Sprintf("%d:%d", resp.ShardID, resp.NodeID)
	c.snapshots[key] = rfSnapshotEntry{
		shardID:   resp.ShardID,
		nodeID:    resp.NodeID,
		domain:    resp.Domain,
		height:    resp.Height,
		stateRoot: resp.StateRoot,
		stateJSON: resp.StateJSON,
		bytesSent: resp.BytesSent,
		bytesRecv: resp.BytesRecv,
	}

	expectedNodes := int((c.cfg.ShardNum + 1) * c.cfg.NodeNum)
	if len(c.snapshots) >= expectedNodes {
		c.finalizeAudit()
	}
}

func (c *RFChainCommittee) finalizeAudit() {
	if c.phase == "done" {
		return
	}

	agreed := true
	domainRoots := make(map[string]string)
	domainHeights := make(map[string]uint64)
	states := make(map[string]*rfchain.State)

	var totalSent, totalRecv uint64

	for _, snap := range c.snapshots {
		totalSent += snap.bytesSent
		totalRecv += snap.bytesRecv

		if prev, ok := domainRoots[snap.domain]; ok {
			if prev != snap.stateRoot || domainHeights[snap.domain] != snap.height {
				agreed = false
			}
		} else {
			domainRoots[snap.domain] = snap.stateRoot
			domainHeights[snap.domain] = snap.height

			var st rfchain.State
			if err := json.Unmarshal(snap.stateJSON, &st); err == nil {
				states[snap.domain] = &st
			}
		}
	}

	actual, err := rfchain.TotalConserved(states)
	conservedOK := err == nil && actual.Cmp(c.expectedTotal) == 0
	actualStr := ""
	if actual != nil {
		actualStr = actual.String()
	}

	if err != nil {
		slog.Error("rfchain conservation check error", "err", err)
	}

	c.stats.SetAudit(rfchainstats.AuditSummary{
		ConservationOK: conservedOK,
		ExpectedTotal:  c.expectedTotal.String(),
		ActualTotal:    actualStr,
		AgreedOK:       agreed,
		BytesSent:      totalSent,
		BytesRecv:      totalRecv,
		ShardCounts:    make(map[string]int),
	})

	slog.Info("rfchain final audit complete",
		"conservation_ok", conservedOK,
		"expected", c.expectedTotal.String(),
		"actual", actualStr,
		"all_replicas_agreed", agreed,
		"snapshots", len(c.snapshots))

	c.phase = "done"
}

func (c *RFChainCommittee) accountShard(addr account.Address) int64 {
	if c.dynamic {
		return int64(c.state.GetVertexLocation(partition.Vertex{Addr: addr}))
	}

	return partition.DefaultAccountLoc(addr, c.cfg.ShardNum)
}

func (c *RFChainCommittee) shardIDFromDomain(domain string) int64 {
	var id int64
	if len(domain) > 2 && domain[:2] == "TS" {
		_, _ = fmt.Sscanf(domain[2:], "%d", &id)
		return id
	}

	return c.cfg.RFChain.ManagerShardID
}

func (c *RFChainCommittee) mapToClusterAccount(raw account.Address) account.Address {
	id := rfchain.AddrToID(raw)
	if _, ok := c.mat.AccountKeys[id]; ok {
		return raw
	}

	sum := sha256.Sum256(raw[:])
	idx := binary.BigEndian.Uint64(sum[:8])

	return c.mat.Accounts[idx%uint64(len(c.mat.Accounts))]
}

func (c *RFChainCommittee) pickAlternateAccount(exclude account.Address) account.Address {
	for _, a := range c.mat.Accounts {
		if a != exclude {
			return a
		}
	}

	return exclude
}

func (c *RFChainCommittee) sendCmdsToShard(ctx context.Context, shardID int64, cmds []rfchain.Command) error {
	if len(cmds) == 0 {
		return nil
	}

	leader, err := c.r.GetLeader(shardID)
	if err != nil {
		return fmt.Errorf("GetLeader(%d): %w", shardID, err)
	}

	w, err := message.WrapMsg(&message.RFChainCmdMsg{Commands: cmds})
	if err != nil {
		return fmt.Errorf("WrapMsg RFChainCmd: %w", err)
	}

	go c.conn.SendMsg2Dest(ctx, leader, w)

	return nil
}

func (c *RFChainCommittee) sendCmdsToManager(ctx context.Context, cmds []rfchain.Command) error {
	if len(cmds) == 0 {
		return nil
	}

	leader, err := c.r.GetManagerLeader()
	if err != nil {
		return fmt.Errorf("GetManagerLeader: %w", err)
	}

	w, err := message.WrapMsg(&message.RFChainCmdMsg{Commands: cmds})
	if err != nil {
		return fmt.Errorf("WrapMsg RFChainCmd: %w", err)
	}

	go c.conn.SendMsg2Dest(ctx, leader, w)

	return nil
}
