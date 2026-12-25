package supervisor

import (
	"context"
	"fmt"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"time"

	"github.com/HuangLab-SYSU/block-emulator-x/config"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/message"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/network"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/network/rpcserver"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/nodetopo"
	"github.com/HuangLab-SYSU/block-emulator-x/supervisor/committee"
	"github.com/HuangLab-SYSU/block-emulator-x/supervisor/measure"
	"github.com/HuangLab-SYSU/block-emulator-x/supervisor/measure/brokerstats"
	"github.com/HuangLab-SYSU/block-emulator-x/supervisor/measure/relaystats"
	"github.com/HuangLab-SYSU/block-emulator-x/supervisor/measure/rfchainstats"
)

const wmBufferSize = 1 << 16

type Supervisor struct {
	r    nodetopo.NodeMapper  // r give the information of other nodes.
	conn *network.ConnHandler // conn is the p2p-connections among consensus nodes, i.e., network layer.

	committee committee.Committee // committee controls the message sending and some consensus algorithms.

	measure       measure.Measure            // measure is the stats' module.
	measureMsgBuf chan *rpcserver.WrappedMsg // measureMsgBuf is the buffer of wrapped messages.
	measureDone   chan struct{}              // measureDone is to make sure that the measure subroutine will quit.

	cfg config.SupervisorCfg
}

func NewSupervisor(conn *network.ConnHandler, r nodetopo.NodeMapper, cfg config.SupervisorCfg) (*Supervisor, error) {
	var (
		ms  measure.Measure
		com committee.Committee
		err error
	)

	switch cfg.ConsensusType {
	case config.StaticRelayConsensus:
		ms, err = relaystats.NewRelayStats(cfg.ResultOutputDir)
		if err != nil {
			return nil, fmt.Errorf("failed to initialize relay stats: %w", err)
		}

		com, err = committee.NewStaticRelayCommittee(conn, r, cfg)
		if err != nil {
			return nil, fmt.Errorf("failed to init a StaticRelayCommittee: %w", err)
		}
	case config.StaticBrokerConsensus:
		ms, err = brokerstats.NewBrokerStats(cfg.ResultOutputDir)
		if err != nil {
			return nil, fmt.Errorf("failed to initialize broker stats: %w", err)
		}

		com, err = committee.NewStaticBrokerCommittee(conn, r, cfg)
		if err != nil {
			return nil, fmt.Errorf("failed to init a StaticBrokerCommittee: %w", err)
		}
	case config.CLPARelayConsensus:
		ms, err = relaystats.NewRelayStats(cfg.ResultOutputDir)
		if err != nil {
			return nil, fmt.Errorf("failed to initialize relay stats: %w", err)
		}

		com, err = committee.NewCLPARelayCommittee(conn, r, cfg)
		if err != nil {
			return nil, fmt.Errorf("failed to init a CLPARelayCommittee: %w", err)
		}
	case config.CLPABrokerConsensus:
		ms, err = brokerstats.NewBrokerStats(cfg.ResultOutputDir)
		if err != nil {
			return nil, fmt.Errorf("failed to initialize broker stats: %w", err)
		}

		com, err = committee.NewCLPABrokerCommittee(conn, r, cfg)
		if err != nil {
			return nil, fmt.Errorf("failed to init a CLPABrokerCommittee: %w", err)
		}
	case config.StaticNMBrokerConsensus,
		config.StaticMMBrokerConsensus,
		config.StaticRFChainConsensus,
		config.CLPANMBrokerConsensus,
		config.CLPAMMBrokerConsensus,
		config.CLPARFChainConsensus:
		part := "hash"
		if cfg.IsDynamicRFChain() {
			part = "clpa"
		}

		rfs, err := rfchainstats.NewRFChainStats(
			cfg.ResultOutputDir, cfg.RFChainMode(), part,
			cfg.ShardNum, cfg.NodeNum, cfg.RFChain.BrokerNum,
		)
		if err != nil {
			return nil, fmt.Errorf("failed to initialize rfchain stats: %w", err)
		}

		ms = rfs

		com, err = committee.NewRFChainCommittee(conn, r, cfg, rfs)
		if err != nil {
			return nil, fmt.Errorf("failed to init an RFChainCommittee: %w", err)
		}
	default:
		return nil, fmt.Errorf("undefined consensus type: %s", cfg.ConsensusType)
	}

	// create and valid cfg output path
	if err = os.MkdirAll(cfg.ResultOutputDir, 0o755); err != nil {
		return nil, fmt.Errorf("failed to create result output directory: %w", err)
	}

	return &Supervisor{
		conn: conn,
		r:    r,

		measure:       ms,
		committee:     com,
		measureMsgBuf: make(chan *rpcserver.WrappedMsg, wmBufferSize),
		measureDone:   make(chan struct{}),

		cfg: cfg,
	}, nil
}

func (s *Supervisor) Start() error {
	interval := time.Second
	if s.cfg.IsRFChainFamily() {
		interval = 100 * time.Millisecond
	}

	tk := time.NewTicker(interval)

	go s.measureSubroutine()

	defer tk.Stop()

	slog.Info("supervisor main-goroutine started")

	for range tk.C {
		if s.committee.ShouldStop() {
			break
		}

		ctx := context.Background()

		// handle messages from connections first
		msgList := s.conn.DrainMsgBuffer()

		for _, msg := range msgList {
			// Handle messages in the measure module which is run in another routine (measure routine)
			s.measureMsgBuf <- msg
			// Handle messages in the contract execution module which in run in another routine.

			// The messages should be handled by the committee
			if err := s.committee.HandleMsg(ctx, msg); err != nil {
				slog.ErrorContext(ctx, "failed to handle msg", "err", err)
			}
		}

		if err := s.committee.SendTxsAndConsensus(ctx); err != nil {
			slog.ErrorContext(ctx, "failed to send txs and consensus messages", "err", err)
		}
	}

	// close the wrapped message buffer, and wait all measures are handled.
	close(s.measureMsgBuf)
	<-s.measureDone

	// If RF-Chain mode, measure durable disk storage overhead across boltdb and trie_db.
	if rfs, ok := s.measure.(*rfchainstats.RFChainStats); ok {
		expRoot := filepath.Dir(filepath.Clean(s.cfg.ResultOutputDir))
		rfs.SetStorageBytes(dirSizeBytes(filepath.Join(expRoot, "boltdb")) +
			dirSizeBytes(filepath.Join(expRoot, "trie_db")))
	}

	// output the measure result
	if err := s.measure.OutputResultAndClose(); err != nil {
		slog.Error("failed to output result", "err", err)
	} else {
		slog.Info("successfully output the result", "dir", s.cfg.ResultOutputDir)
	}

	// Send 'stop consensus message' to the consensus nodes.
	wMsg, err := message.WrapMsg(&message.StopConsensusMsg{})
	if err != nil {
		return fmt.Errorf("failed to wrap stop consensus message: %w", err)
	}

	destNodes := make([]nodetopo.NodeInfo, 0)

	for i := range s.cfg.ShardNum {
		ls, err := s.r.GetNodesInShard(i)
		if err != nil {
			return fmt.Errorf("get all leaders failed when trying to send stop: %w", err)
		}

		destNodes = append(destNodes, ls...)
	}

	if s.cfg.IsRFChainFamily() {
		mgrNodes, err := s.r.GetManagerNodes()
		if err != nil {
			return fmt.Errorf("get manager nodes failed when trying to send stop: %w", err)
		}

		destNodes = append(destNodes, mgrNodes...)
	}

	s.conn.GroupBroadcastMessage(context.Background(), destNodes, wMsg)

	slog.Info("supervisor is closing")
	s.conn.Close()

	return nil
}

func dirSizeBytes(root string) uint64 {
	var total uint64

	_ = filepath.WalkDir(root, func(_ string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return nil
		}

		if info, e := d.Info(); e == nil {
			total += uint64(info.Size())
		}

		return nil
	})

	return total
}

func (s *Supervisor) measureSubroutine() {
	slog.Info("supervisor measure subroutine started")

	for wm := range s.measureMsgBuf {
		if err := s.measure.UpdateMeasureRecord(wm); err != nil {
			slog.Error("failed to update measure record", "err", err)
		}
	}

	s.measureDone <- struct{}{}
}
