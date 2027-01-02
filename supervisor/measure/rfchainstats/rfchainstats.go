package rfchainstats

import (
	"bytes"
	"encoding/gob"
	"fmt"
	"log/slog"
	"math"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"time"

	"github.com/HuangLab-SYSU/block-emulator-x/pkg/csvwrite"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/message"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/network/rpcserver"
)

const (
	detailCSV = "rfchain_stats_detail_tx_info.csv"
	briefCSV  = "rfchain_stats_brief_info.csv"
)

// TxOutcome records one finalized transaction lifecycle result.
type TxOutcome struct {
	ID         string
	Kind       string // "inner", "ordinary", "compensated", "rolled_back", "unavailable"
	FaultMode  string
	Reason     string
	CrossShard bool
	Source     string
	Dest       string
	Broker     string
	Value      string
	Latency    time.Duration
	Epoch      int64
}

// AuditSummary stores end-of-run conservation, replica agreement, and overhead metrics.
type AuditSummary struct {
	ConservationOK bool
	ExpectedTotal  string
	ActualTotal    string
	AgreedOK       bool
	BytesSent      uint64
	BytesRecv      uint64
	StorageBytes   uint64
	ShardCounts    map[string]int
}

// RFChainStats collects exact RF-Chain metrics and outputs detail + brief CSV reports.
type RFChainStats struct {
	mu        sync.Mutex
	mode      string
	partition string
	shards    int64
	nodes     int64
	brokers   int
	outputDir string
	startTime time.Time
	endTime   time.Time

	outcomes []TxOutcome
	audit    AuditSummary
	cs       *csvwrite.CSVSeqWriter
	closed   bool
}

func NewRFChainStats(
	outputDir, mode, part string,
	shards, nodes int64,
	brokers int,
) (*RFChainStats, error) {
	if err := os.MkdirAll(outputDir, 0o755); err != nil {
		return nil, fmt.Errorf("create rfchain output dir: %w", err)
	}

	header := []string{
		"TxID", "Kind", "FaultMode", "Reason", "CrossShard",
		"Source", "Destination", "Broker", "Value", "LatencySec", "Epoch",
	}

	cs, err := csvwrite.NewCSVSeqWriter(filepath.Join(outputDir, detailCSV), header)
	if err != nil {
		return nil, fmt.Errorf("create detail csv writer: %w", err)
	}

	return &RFChainStats{
		mode:        mode,
		partition:   part,
		shards:      shards,
		nodes:       nodes,
		brokers:     brokers,
		outputDir:   outputDir,
		startTime:   time.Now(),
		cs:          cs,
		audit:       AuditSummary{ShardCounts: make(map[string]int)},
	}, nil
}

func (s *RFChainStats) UpdateMeasureRecord(msg *rpcserver.WrappedMsg) error {
	if msg.GetMsgType() != message.RFChainBlockInfoMessageType {
		return nil
	}

	var info message.RFChainBlockInfoMsg
	if err := gob.NewDecoder(bytes.NewReader(msg.GetPayload())).Decode(&info); err != nil {
		return fmt.Errorf("decode RFChainBlockInfoMsg: %w", err)
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if !info.BlockCommitTime.IsZero() && info.BlockCommitTime.After(s.endTime) {
		s.endTime = info.BlockCommitTime
	}

	return nil
}

func (s *RFChainStats) MarkWorkloadStart() {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.startTime = time.Now()
}

func (s *RFChainStats) RecordOutcome(o TxOutcome) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.closed {
		return
	}

	s.outcomes = append(s.outcomes, o)
	s.endTime = time.Now()

	line := []string{
		o.ID,
		o.Kind,
		o.FaultMode,
		o.Reason,
		fmt.Sprintf("%t", o.CrossShard),
		o.Source,
		o.Dest,
		o.Broker,
		o.Value,
		fmt.Sprintf("%.4f", o.Latency.Seconds()),
		fmt.Sprintf("%d", o.Epoch),
	}

	if err := s.cs.WriteLine2CSV(line); err != nil {
		slog.Error("write rfchain detail row failed", "id", o.ID, "err", err)
	}
}

func (s *RFChainStats) SetAudit(a AuditSummary) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.audit = a
}

func (s *RFChainStats) SetStorageBytes(bytes uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.audit.StorageBytes = bytes
}

func (s *RFChainStats) OutputResultAndClose() error {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.closed = true

	var inner, ordinary, compensated, rolledBack, unavailable, cross int
	latencies := make([]float64, 0, len(s.outcomes))

	for _, o := range s.outcomes {
		if o.CrossShard {
			cross++
		}

		switch o.Kind {
		case "inner":
			inner++
			latencies = append(latencies, o.Latency.Seconds())
		case "ordinary":
			ordinary++
			latencies = append(latencies, o.Latency.Seconds())
		case "compensated":
			compensated++
			latencies = append(latencies, o.Latency.Seconds())
		case "rolled_back":
			rolledBack++
		case "unavailable":
			unavailable++
		}
	}

	delivered := inner + ordinary + compensated
	total := len(s.outcomes)
	elapsed := s.endTime.Sub(s.startTime).Seconds()
	if elapsed <= 0 {
		elapsed = 0.001
	}

	slices.Sort(latencies)
	meanLat, medLat, p95Lat, minLat, maxLat := latencyStats(latencies)
	crossPct := 0.0
	if total > 0 {
		crossPct = float64(cross) * 100.0 / float64(total)
	}

	commKB := float64(s.audit.BytesSent+s.audit.BytesRecv) / 1024.0
	storageKB := float64(s.audit.StorageBytes) / 1024.0
	tps := float64(total) / elapsed
	deliveredTPS := float64(delivered) / elapsed

	header := []string{
		"Mode", "Partition", "Shards", "NodesPerShard", "Brokers",
		"Total", "Delivered", "Inner", "Ordinary", "Compensated", "RolledBack", "Unavailable",
		"TPS", "DeliveredTPS", "MeanLatSec", "MedianLatSec", "P95LatSec", "MinLatSec", "MaxLatSec",
		"CrossShardPct", "CommKB", "StorageKB", "WorkloadSec", "ConservationOK", "AllReplicasAgreed",
	}
	row := []string{
		s.mode, s.partition,
		fmt.Sprintf("%d", s.shards), fmt.Sprintf("%d", s.nodes), fmt.Sprintf("%d", s.brokers),
		fmt.Sprintf("%d", total), fmt.Sprintf("%d", delivered),
		fmt.Sprintf("%d", inner), fmt.Sprintf("%d", ordinary),
		fmt.Sprintf("%d", compensated), fmt.Sprintf("%d", rolledBack), fmt.Sprintf("%d", unavailable),
		fmt.Sprintf("%.3f", tps), fmt.Sprintf("%.3f", deliveredTPS),
		fmt.Sprintf("%.3f", meanLat), fmt.Sprintf("%.3f", medLat), fmt.Sprintf("%.3f", p95Lat),
		fmt.Sprintf("%.3f", minLat), fmt.Sprintf("%.3f", maxLat),
		fmt.Sprintf("%.1f", crossPct), fmt.Sprintf("%.1f", commKB), fmt.Sprintf("%.1f", storageKB),
		fmt.Sprintf("%.3f", elapsed),
		fmt.Sprintf("%t", s.audit.ConservationOK), fmt.Sprintf("%t", s.audit.AgreedOK),
	}

	if err := csvwrite.WriteAllToCSV(filepath.Join(s.outputDir, briefCSV), header, [][]string{row}); err != nil {
		_ = s.cs.Close()
		return fmt.Errorf("write rfchain brief csv: %w", err)
	}

	slog.Info("RF-CHAIN BENCHMARK SUMMARY",
		"mode", s.mode,
		"partition", s.partition,
		"shards", s.shards,
		"nodes", s.nodes,
		"brokers", s.brokers,
		"delivered", fmt.Sprintf("%d/%d", delivered, total),
		"inner", inner,
		"ordinary", ordinary,
		"compensated", compensated,
		"rolled_back", rolledBack,
		"unavailable", unavailable,
		"tps", fmt.Sprintf("%.3f", tps),
		"delivered_tps", fmt.Sprintf("%.3f", deliveredTPS),
		"mean_lat_s", fmt.Sprintf("%.3f", meanLat),
		"p95_lat_s", fmt.Sprintf("%.3f", p95Lat),
		"cross_pct", fmt.Sprintf("%.1f%%", crossPct),
		"comm_kb", fmt.Sprintf("%.1f", commKB),
		"storage_kb", fmt.Sprintf("%.1f", storageKB),
		"workload_s", fmt.Sprintf("%.3f", elapsed),
		"conservation", s.audit.ConservationOK,
		"all_replicas_agreed", s.audit.AgreedOK,
	)

	return s.cs.Close()
}

func latencyStats(sorted []float64) (mean, med, p95, minV, maxV float64) {
	n := len(sorted)
	if n == 0 {
		return 0, 0, 0, 0, 0
	}

	sum := 0.0
	for _, v := range sorted {
		sum += v
	}

	mean = sum / float64(n)
	minV = sorted[0]
	maxV = sorted[n-1]

	if n%2 == 1 {
		med = sorted[n/2]
	} else {
		med = (sorted[n/2-1] + sorted[n/2]) / 2.0
	}

	idx := int(math.Ceil(0.95*float64(n))) - 1
	if idx < 0 {
		idx = 0
	}

	if idx >= n {
		idx = n - 1
	}

	p95 = sorted[idx]

	return mean, med, p95, minV, maxV
}
