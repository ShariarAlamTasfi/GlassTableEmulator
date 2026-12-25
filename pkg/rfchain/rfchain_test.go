package rfchain

import (
	"math/big"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/HuangLab-SYSU/block-emulator-x/config"
)

func testCluster(t *testing.T, shards, nodes int64, brokers int) (*ClusterMaterial, Config) {
	t.Helper()

	sys := config.SystemCfg{
		ShardNum:       shards,
		NodeNum:        nodes,
		ConsensusType:  config.StaticRFChainConsensus,
		BlockSizeLimit: 16,
		RFChain:        config.DefaultRFChainCfg(shards),
	}
	sys.RFChain.BrokerNum = brokers
	sys.RFChain.AccountNum = 12
	sys.RFChain.TimeoutMS = 1500
	mat := BuildClusterMaterial(sys)

	return mat, mat.Config
}

func makeCert(t *testing.T, mat *ClusterMaterial, domain string, height uint64, prev string,
	st *State, cmd Command, ev Event, ts uint64,
) Certificate {
	t.Helper()

	ex := ExecutedTransaction{Command: cmd, Event: ev}
	levels, err := BuildBlockMerkleLevels([]ExecutedTransaction{ex})
	require.NoError(t, err)

	h := BlockHeader{
		Network:           mat.Config.Network,
		Domain:            domain,
		Height:            height,
		Previous:          prev,
		Timestamp:         ts,
		StateRoot:         st.Root(),
		TransactionsCount: 1,
	}
	proof, err := BlockProofFromLevels(h, ex, 0, levels)
	require.NoError(t, err)

	sigs := make([]Attestation, 0, Quorum(len(mat.Config.Committees[domain].Members)))
	for i, m := range mat.Config.Committees[domain].Members {
		if i >= Quorum(len(mat.Config.Committees[domain].Members)) {
			break
		}

		sigs = append(sigs, SignBlockHeader(proof.Header, m.ID, mat.NodeKeys[m.ID]))
	}

	entry := Entry{
		Network:     mat.Config.Network,
		Domain:      domain,
		Height:      height,
		Previous:    prev,
		CommandHash: CommandHash(cmd),
		StateRoot:   st.Root(),
		Timestamp:   ts,
		Event:       ev,
	}
	cert := Certificate{Phase: "final", Entry: entry, Signatures: sigs, Block: &proof}
	require.NoError(t, VerifyCertificate(mat.Config, cert))

	return cert
}

func TestDepositForFormula(t *testing.T) {
	t.Parallel()

	// r=10, Rmax=100, gamma=0 => eta = 0.4 + 0.1*0.1 = 0.41 => 410000000
	dep, err := DepositFor("1000000000", 10, 100, 0)
	require.NoError(t, err)
	require.Equal(t, "410000000", dep)

	// Cap at eta = 0.5
	dep, err = DepositFor("1000", 100, 100, 1000000)
	require.NoError(t, err)
	require.Equal(t, "500", dep)
}

func TestRFChainEndToEndOrdinaryCompensateAndMMRollback(t *testing.T) {
	t.Parallel()

	mat, cfg := testCluster(t, 3, 4, 2)
	ms := NewState(cfg, "MS3")
	ts0 := NewState(cfg, "TS0")
	ts1 := NewState(cfg, "TS1")
	ts2 := NewState(cfg, "TS2")
	prev := GenesisPreviousHash()

	expected, err := TotalConserved(map[string]*State{"MS3": ms, "TS0": ts0, "TS1": ts1, "TS2": ts2})
	require.NoError(t, err)

	brokerID := AddrToID(mat.Brokers[0])
	// Reject self-reported gamma != 0.
	badFund := Command{
		Type: OpFund, ID: "fund-bad", Actor: brokerID, BrokerID: brokerID,
		Liquid: "1000000000", Gamma: 100000,
	}
	SignCommand(&badFund, mat.BrokerKeys[brokerID])
	_, _, err = ts0.Apply(cfg, badFund)
	require.Error(t, err)

	// Fund & register broker 0.
	fund := Command{Type: OpFund, ID: "fund-0", Actor: brokerID, BrokerID: brokerID, Liquid: "1000000000"}
	SignCommand(&fund, mat.BrokerKeys[brokerID])
	ts0, ev, err := ts0.Apply(cfg, fund)
	require.NoError(t, err)
	fundCert := makeCert(t, mat, "TS0", 1, prev, ts0, fund, ev, 1000)

	reg := Command{Type: OpRegister, ID: "reg-0", Actor: brokerID, BrokerID: brokerID, Proofs: []Certificate{fundCert}}
	SignCommand(&reg, mat.BrokerKeys[brokerID])
	ms, ev, err = ms.Apply(cfg, reg)
	require.NoError(t, err)
	require.Equal(t, "registered", ev.Type)

	// Route TS0 -> TS2 works (3-shard bug 8 check).
	sel, err := SelectBrokerForRoute(ms, cfg, "TS0", "TS2", "100")
	require.NoError(t, err)
	require.Equal(t, brokerID, sel)

	// Find one account in TS0 and one in TS2.
	var sender, recipient string
	for id := range cfg.Genesis["TS0"] {
		if id != brokerID && id != AddrToID(mat.Brokers[1]) {
			sender = id
			break
		}
	}

	for id := range cfg.Genesis["TS2"] {
		if id != brokerID && id != AddrToID(mat.Brokers[1]) {
			recipient = id
			break
		}
	}

	require.NotEmpty(t, sender)
	require.NotEmpty(t, recipient)

	// --- Scenario 1: RF-Chain malicious wrong_value -> compensate -> deliver -> ack ---
	p := PaymentTerms{
		ID: "p-comp", Source: "TS0", Destination: "TS2",
		Sender: sender, Recipient: recipient, Broker: brokerID, Value: "500", Nonce: 0,
	}
	resCmd := Command{Type: OpReserve, ID: "res-1", Actor: sender, Payment: &p}
	SignCommand(&resCmd, mat.AccountKeys[sender])
	ms, ev, err = ms.Apply(cfg, resCmd)
	require.NoError(t, err)
	resCert := makeCert(t, mat, "MS3", 1, prev, ms, resCmd, ev, 1000)

	ts0.Clock = 1000
	spCmd := Command{Type: OpSourcePay, ID: "sp-1", Actor: sender, Payment: &p, Proofs: []Certificate{resCert}}
	SignCommand(&spCmd, mat.AccountKeys[sender])
	SignBrokerCommand(&spCmd, mat.BrokerKeys[brokerID])
	ts0, ev, err = ts0.Apply(cfg, spCmd)
	require.NoError(t, err)
	spCert := makeCert(t, mat, "TS0", 2, prev, ts0, spCmd, ev, 1000)

	ts2.Clock = 1050
	armCmd := Command{Type: OpArm, ID: "arm-1", Payment: &p, Proofs: []Certificate{spCert}}
	ts2, ev, err = ts2.Apply(cfg, armCmd)
	require.NoError(t, err)

	ts2.Clock = 1100
	attCmd := Command{
		Type: OpAttempt, ID: "att-1", Actor: brokerID, Payment: &p,
		Attempt: &Attempt{Recipient: recipient, Value: "501"},
	}
	SignCommand(&attCmd, mat.BrokerKeys[brokerID])
	ts2, ev, err = ts2.Apply(cfg, attCmd)
	require.NoError(t, err)
	require.Equal(t, "closed", ev.Type)
	require.Equal(t, "wrong_value", ev.Reason)
	closedCert := makeCert(t, mat, "TS2", 1, prev, ts2, attCmd, ev, 1100)

	compCmd := Command{Type: OpCompensate, ID: "comp-1", Payment: &p, Proofs: []Certificate{spCert, closedCert}}
	ms, ev, err = ms.Apply(cfg, compCmd)
	require.NoError(t, err)
	compCert := makeCert(t, mat, "MS3", 2, prev, ms, compCmd, ev, 1150)

	delCmd := Command{Type: OpDeliver, ID: "del-1", Payment: &p, Proofs: []Certificate{compCert}}
	ts2, ev, err = ts2.Apply(cfg, delCmd)
	require.NoError(t, err)
	delCert := makeCert(t, mat, "TS2", 2, prev, ts2, delCmd, ev, 1200)

	ackCmd := Command{Type: OpAck, ID: "ack-1", Payment: &p, Proofs: []Certificate{delCert}}
	ms, ev, err = ms.Apply(cfg, ackCmd)
	require.NoError(t, err)
	require.Equal(t, "acked", ev.Type)
	require.Equal(t, int64(5), ms.Brokers[brokerID].Reputation)

	actual, err := TotalConserved(map[string]*State{"MS3": ms, "TS0": ts0, "TS1": ts1, "TS2": ts2})
	require.NoError(t, err)
	require.Equal(t, 0, expected.Cmp(actual), "expected %s got %s", expected, actual)

	// --- Scenario 2: MM rollback path preserves conservation too ---
	p2 := PaymentTerms{
		ID: "p-rb", Source: "TS0", Destination: "TS2",
		Sender: sender, Recipient: recipient, Broker: brokerID, Value: "250", Nonce: 1,
	}
	res2 := Command{Type: OpReserve, ID: "res-2", Actor: sender, Payment: &p2}
	SignCommand(&res2, mat.AccountKeys[sender])
	ms, ev, err = ms.Apply(cfg, res2)
	require.NoError(t, err)
	res2Cert := makeCert(t, mat, "MS3", 3, prev, ms, res2, ev, 1300)

	ts0.Clock = 1300
	sp2 := Command{Type: OpSourcePay, ID: "sp-2", Actor: sender, Payment: &p2, Proofs: []Certificate{res2Cert}}
	SignCommand(&sp2, mat.AccountKeys[sender])
	SignBrokerCommand(&sp2, mat.BrokerKeys[brokerID])
	ts0, ev, err = ts0.Apply(cfg, sp2)
	require.NoError(t, err)
	sp2Cert := makeCert(t, mat, "TS0", 3, prev, ts0, sp2, ev, 1300)

	ts2.Clock = 1320
	arm2 := Command{Type: OpArm, ID: "arm-2", Payment: &p2, Proofs: []Certificate{sp2Cert}}
	ts2, _, err = ts2.Apply(cfg, arm2)
	require.NoError(t, err)

	ts2.Clock = 1350
	att2 := Command{
		Type: OpAttempt, ID: "att-2", Actor: brokerID, Payment: &p2,
		Attempt: &Attempt{Recipient: sender, Value: "250"},
	}
	SignCommand(&att2, mat.BrokerKeys[brokerID])
	ts2, ev, err = ts2.Apply(cfg, att2)
	require.NoError(t, err)
	require.Equal(t, "wrong_receiver", ev.Reason)
	closed2Cert := makeCert(t, mat, "TS2", 3, prev, ts2, att2, ev, 1350)

	rbCmd := Command{Type: OpSourceRollback, ID: "rb-2", Payment: &p2, Proofs: []Certificate{sp2Cert, closed2Cert}}
	ts0, ev, err = ts0.Apply(cfg, rbCmd)
	require.NoError(t, err)
	rbCert := makeCert(t, mat, "TS0", 4, prev, ts0, rbCmd, ev, 1400)

	cancelCmd := Command{Type: OpCancel, ID: "cancel-2", Payment: &p2, Proofs: []Certificate{rbCert}}
	ms, ev, err = ms.Apply(cfg, cancelCmd)
	require.NoError(t, err)
	require.Equal(t, "rolled_back", ms.Payments["p-rb"].Status)
	require.Equal(t, int64(0), ms.Brokers[brokerID].Reputation)

	actual, err = TotalConserved(map[string]*State{"MS3": ms, "TS0": ts0, "TS1": ts1, "TS2": ts2})
	require.NoError(t, err)
	require.Equal(t, new(big.Int).String(), new(big.Int).Sub(expected, actual).String())
}
