# GlassTableEmulator

**RF-Chain on BlockEmulator-X** — a full integration of the **RF-Chain** (*rollback-free inter-shard transaction processing scheme against malicious brokers*) protocol onto **BlockEmulator-X v2.0** (`github.com/HuangLab-SYSU/block-emulator-x`).

It runs **real multi-process gRPC + PBFT consensus** across `k` Transaction Shards (`0..k-1`), a **dedicated on-chain Manager Shard** (`shard_id = k`), and a **Supervisor** (`shard_id = 2147483647`), with **durable BoltDB + LevelDB/Ethereum MPT StateDB storage**, **Ed25519 cryptographic signing & `2f+1` quorum certificates**, **CLPA dynamic account migration**, and **real byte/storage/conservation metering**.

Supported **6 comparison modes**:
- **`static_nm_broker` / `clpa_nm_broker` (NM):** Normal Mode — all brokers honest baseline.
- **`static_mm_broker` / `clpa_mm_broker` (MM):** Malicious Mode — BrokerChain-style source-shard rollback on broker failure (`OpSourceRollback` + `OpCancel`).
- **`static_rfchain` / `clpa_rfchain` (RF-Chain):** Rollback-Free Mode — collateral-backed compensation on the Manager Shard without rolling back the source shard (`OpCompensate` + `OpDeliver` + `OpAck`).
- **Hash vs. CLPA partitioning:** Static modulo-`k` addressing vs. dynamic CLPA community-aware migration (brokers stay pinned across all TX shards).

*(Original BlockEmulator-X legacy modes `static_relay`, `static_broker`, `clpa_relay`, and `clpa_broker` remain intact and compatible. Original upstream documentation is preserved in [UPSTREAM_README.md](UPSTREAM_README.md).)*

---

## Key Features & Fixes Included

- **Zero new external dependencies:** Uses only Go's standard library (`crypto/ed25519`, `crypto/sha256`, `encoding/json`, `encoding/gob`, `math/big`) on top of BlockEmulator-X's existing `go.mod` (`go mod tidy -diff` clean).
- **Dedicated PBFT Manager Shard (`shard_id = k`):** True `2f+1` quorum certificates for `reserved`, `compensation_authorized`, `finished`, `acked`, and `cancelled`, while keeping `0..k-1` as pure TX shards.
- **RLP-safe & `gob`-safe transaction payload:** `transaction.RFChainTxOpt` (`uint8` opcode + `[]byte` JSON + `[]byte` ID) avoids `go-ethereum/rlp` restrictions without altering BlockEmulator-X's `block.Header`.
- **Collateral & reputation engine (`pkg/rfchain`):**
  - Exact `math/big.Int` deposit formula: `η = min(0.4 + 0.1 × (r / R_max + γ), 0.5)`, `D = ⌊η × L⌋`.
  - Rejects non-zero self-reported `γ` at funding (`OpFund`).
  - Route-aware broker selection (`SelectBrokerForRoute`) ensuring brokers hold funded accounts in both source and destination shards.
  - Fault injection (`wrong_value`, `wrong_receiver`, `withhold` timeout, `insufficient_liquidity`) with configurable malicious ratio `α %`.
  - End-of-run **`TotalConserved`** balance audit & **all-replica agreement** (`StateRoot` + `Height`) check.
- **Real wire-byte & storage metering:** Atomic gRPC payload counters (`RPCConn.TrafficBytes()`) + real `boltdb/` and `trie_db/` directory sizing.
- **Custom dataset support:** Supports both **9-column Ethereum/`HardcodedRFchain` CSVs** (`rfchain_csv_source`) and **13-column XBlock Ethereum CSVs** (`csv_source`), plus `random_source`.
- **Bugs fixed in BlockEmulator-X during migration:**
  - `brokerstats.go`: Fixed nanoseconds-labeled-as-seconds bug and added divide-by-zero guards (`safeDiv`).
  - `relaystats.go`: Added divide-by-zero guards (`safeDiv`).
  - `pkg/core/txpool/queue/queue.go`: Fixed inverted byte-packing condition (`size < n` → `size > n`).
  - `pkg/chain/txexecute.go`: Added missing `CanTransfer` check on `Sigma2BrokerStage`.
  - `consensus/pbft/migration/migration.go`: Sorted `CurModifiedMap` deterministically before building migration blocks.
  - `consensus/pbft/node.go`: Populated `ShardID`/`NodeID` on `PreprepareMsg`, validated catchup blocks, lowered RF-Chain PBFT tick to `100ms`, and added `deferredPreprep` queue so early future-sequence `PRE-PREPARE`s wait for their parent commit before `StateRoot` validation.
  - `consensus/pbft/insideop/dynamicshardop.go`: Bypassed legacy `BrokerStage` re-routing for RF-Chain txs.
  - `consensus/pbft/insideop/migrationblockop/migrationblockop.go`: Emitted `RFChainBlockInfoMsg{Epoch: newEpoch}` after migration commits for deadlock-free CLPA epoch sync.

---

## Repository Structure (RF-Chain Additions Highlighted)

```text
.
├── config/
│   ├── config_rfchain.go              # NEW: RFChainCfg, defaults, validation, mode helpers
│   ├── config.go / config_consensus.go # MOD: 6 new modes + RFChain config wiring
├── config.yaml                        # MOD: Documented rfchain: YAML section
├── pkg/
│   ├── rfchain/                       # NEW: Core RF-Chain protocol package
│   │   ├── types.go                   # Command, Event, PaymentTerms, Certificate, opcodes
│   │   ├── crypto.go                  # Ed25519 signing & quorum certificate verification
│   │   ├── block.go                   # BlockHeader & Merkle inclusion proofs
│   │   ├── state.go                   # DepositFor, escrow, reputation, MM rollback, TotalConserved
│   │   ├── store.go                   # BoltDB rfchain.db persistence
│   │   ├── keys.go                    # Deterministic Ed25519 cluster keys & genesis builder
│   │   └── rfchain_test.go            # Unit tests (formula, 3-shard, comp, MM, conservation)
│   ├── chain/
│   │   ├── rfchaintxexec.go           # NEW: RF-Chain execution mirroring into geth StateDB
│   │   ├── chain.go / txexecute.go    # MOD: RF-Chain commit, migration sync, CanTransfer fix
│   ├── core/transaction/
│   │   ├── transaction.go             # MOD: RFChainTxType & RLP-safe RFChainTxOpt
│   │   └── rfchain_rlp_test.go        # NEW: RLP + gob roundtrip test
│   ├── message/
│   │   ├── rfchainmsg.go              # NEW: RFChainCmd, HeaderSig, Receipt, BlockInfo, Snapshot
│   │   └── message.go                 # MOD: Registered RF-Chain message types
│   ├── network/clientconnrpc/rpcconn.go # MOD: Atomic bytesSent/bytesRecv metering
│   └── nodetopo/                      # MOD: Dedicated ManagerShardID getters
├── consensus/pbft/
│   ├── node.go                        # MOD: Manager shard wiring, 100ms tick, deferredPreprep
│   ├── insideop/
│   │   ├── rfchainmanagerop.go        # NEW: Dedicated Manager Shard ShardInsideOp
│   │   ├── dynamicshardop.go          # MOD: RF-Chain bypass for legacy BrokerStage logic
│   │   ├── migrationblockop/migrationblockop.go # MOD: CLPA epoch-sync notification
│   │   └── txblockop/rfchaintxblockop.go # NEW: Quorum header signing & Merkle receipt emitter
│   └── outsideop/rfchainoutside.go    # NEW: RF-Chain cmds, sigs, snapshots, CLPA handler
├── supervisor/
│   ├── supervisor.go                  # MOD: 6 modes, 100ms ticker, storage sizing, MS stop msg
│   ├── committee/rfchaincommittee.go  # NEW: Full NM/MM/RF-Chain × Static/CLPA orchestrator
│   ├── measure/rfchainstats/rfchainstats.go # NEW: Detail + brief CSV stats & console summary
│   └── txsource/rfchaincsv/rfchaincsv.go    # NEW: 9-column Ethereum CSV reader
└── scripts/
    └── run_rfchain.ps1                # NEW: Interactive & non-interactive Windows runner
```

---

## 1. Prerequisites & Installation

### Requirements
- **OS:** Windows 10/11 (PowerShell 5.1+) — the Go binaries also build on Linux/macOS.
- **Go:** **Go 1.25.7 or newer** (tested with **Go 1.27.5**).
- **Git:** To clone the repository.
- **Hardware:** Works comfortably on a standard laptop CPU (`k = 2–3` TX shards, `n = 4` nodes/shard, `12–40` txs).

### Install Go & Git

**Windows (`winget`):**
```powershell
winget install --id GoLang.Go --exact --accept-package-agreements --accept-source-agreements
winget install --id Git.Git --exact --accept-package-agreements --accept-source-agreements
```
> Close and reopen PowerShell after installation so `go` and `git` are on your `PATH`.

**Linux (Ubuntu/Debian):**
```bash
sudo apt update && sudo apt install -y golang-go git
```

**macOS (Homebrew):**
```bash
brew install go git
```

### Verify Installation
```powershell
go version
git --version
```

---

## 2. Clone & Download Dependencies

```powershell
git clone https://github.com/ShariarAlamTasfi/GlassTableEmulator.git
cd GlassTableEmulator
go mod download
```

Verify the module files and build everything:
```powershell
go mod tidy -diff
go build ./...
```

---

## 3. Run Static Checks & Unit Tests

```powershell
go vet ./...
go test -gcflags=all='-N -l' -count=1 ./...
```

Run just the RF-Chain & core tests quickly:
```powershell
go test -v -gcflags=all='-N -l' -count=1 ./pkg/rfchain ./pkg/core/transaction ./config ./consensus/pbft ./pkg/chain ./supervisor/measure/...
```

---

## 4. Run Real Multi-Process Simulations (Recommended)

### Option A: Interactive Windows Runner
```powershell
powershell -ExecutionPolicy Bypass -File ".\scripts\run_rfchain.ps1"
```
Press **Enter** to accept the low-CPU defaults, or choose your own:
- **Mode:** `compare` (runs **NM + MM + RF-Chain**), `rfchain`, `nm`, or `mm`
- **Partition:** `hash`, `clpa`, or `both`
- **TX shards `k`:** e.g. `2` or `3` *(spawns `(k + 1) × n + 1` real OS processes)*
- **Nodes per shard `n`:** `4` *(must satisfy `n >= 4` and `(n - 1) % 3 == 0`: `4, 7, 10, ...`)*
- **Brokers `bs`:** e.g. `3`
- **Transactions:** e.g. `12`, `16`, `20`, or `40`
- **Malicious ratio `α %`:** `0`–`100` (e.g. `50`; ignored in `nm` mode)
- **Batch size / Concurrency / Timeout (ms):** e.g. `8` / `8` / `4000`
- **CSV path:** leave blank to use `random_source`, or enter your **9-column CSV** path

### Option B: Non-Interactive Reproducible Commands

**3-mode comparison (`nm`, `mm`, `rfchain` × `hash`, 13 processes each):**
```powershell
powershell -ExecutionPolicy Bypass -File ".\scripts\run_rfchain.ps1" `
  -NonInteractive -Mode compare -Partition hash `
  -Shards 2 -NodesPerShard 4 -Brokers 3 `
  -TxCount 16 -FaultRate 50 -BatchSize 4 -Concurrency 6 -TimeoutMs 4000
```

**CLPA dynamic sharding (`clpa_rfchain`, 13 processes):**
```powershell
powershell -ExecutionPolicy Bypass -File ".\scripts\run_rfchain.ps1" `
  -NonInteractive -Mode rfchain -Partition clpa `
  -Shards 2 -NodesPerShard 4 -Brokers 3 `
  -TxCount 16 -FaultRate 50 -BatchSize 4 -Concurrency 6 -TimeoutMs 4000
```

**3-shard simulation (`TS0/TS1/TS2` + `MS3` + Supervisor = 17 processes):**
```powershell
powershell -ExecutionPolicy Bypass -File ".\scripts\run_rfchain.ps1" `
  -NonInteractive -Mode rfchain -Partition hash `
  -Shards 3 -NodesPerShard 4 -Brokers 3 `
  -TxCount 12 -FaultRate 50 -BatchSize 4 -Concurrency 6 -TimeoutMs 4000 -PortBase 36000
```

---

## 5. Using Your Own Dataset

Two CSV formats are supported:

1. **9-column Ethereum / `HardcodedRFchain` CSV** (`rfchain_csv_source`):
   ```text
   blockNumber,timestamp,txHash,from,to,value,gasPrice,gasUsed,isError
   ```
   Pass directly with `-CsvPath`:
   ```powershell
   powershell -ExecutionPolicy Bypass -File ".\scripts\run_rfchain.ps1" `
     -Mode compare -Partition hash -Shards 2 -NodesPerShard 4 -Brokers 3 `
     -TxCount 100 -FaultRate 50 -CsvPath "C:\path\to\your_txs.csv"
   ```
2. **13-column XBlock Ethereum CSV** (`csv_source`):
   Set `tx_source_type: "csv_source"` and `tx_source_file: "<path>"` in `config.yaml`.

*Any CSV wallet address is deterministically mapped (SHA-256 over all 20 bytes) to one of the funded Ed25519 cluster accounts (`rfchain.account_num`, default `12`). Self-transfers, invalid hex addresses, and `value <= 0` rows are skipped automatically.*

---

## 6. How to Check Output & Statistics

Each session writes to `exp\rf-session-<timestamp>\`:

1. **Console summary table** (printed immediately when runs finish).
2. **`results_summary.csv`** — combined graph-ready table across all modes in the session.
3. **`<run-name>\results\rfchain_stats_brief_info.csv`** — 25 real measured metrics:
   `Mode, Partition, Shards, NodesPerShard, Brokers, Total, Delivered, Inner, Ordinary, Compensated, RolledBack, Unavailable, TPS, DeliveredTPS, MeanLatSec, MedianLatSec, P95LatSec, MinLatSec, MaxLatSec, CrossShardPct, CommKB, StorageKB, WorkloadSec, ConservationOK, AllReplicasAgreed`
4. **`<run-name>\results\rfchain_stats_detail_tx_info.csv`** — per-transaction trace:
   `TxID, Kind, FaultMode, Reason, CrossShard, Source, Destination, Broker, Value, LatencySec, Epoch`
5. **BlockEmulator-X built-in files:**
   - `<run-name>\block_record\shard=<s>_node=<n>\block_record.csv`
   - `<run-name>\logs\shard=2147483647_node=0\info.log` *(ends with `RF-CHAIN BENCHMARK SUMMARY`)*

### What to Verify After a Run
- **`ConservationOK` = `true`**: Total tokens across all TX shards + Manager Shard broker deposits + in-flight funding/outbox exactly equals initial genesis supply.
- **`AllReplicasAgreed` = `true`**: Every replica inside each shard agrees on the exact same `StateRoot` and `Height`.
- **Expected mode behavior:**
  - `nm`: `Compensated = 0`, `RolledBack = 0`, all cross-shard txs are `Ordinary`.
  - `mm`: `Compensated = 0`, malicious cross-shard txs show `RolledBack > 0`.
  - `rfchain`: `RolledBack = 0`, malicious cross-shard txs show `Compensated > 0` and `Delivered = Total`.

---

## 7. Real Verified Sample Results (Low-CPU Windows Machine)

Actual live multi-process output (`go1.27.5`, gRPC, BoltDB + LevelDB, Ed25519 `2f+1` certs, `TimeoutMs = 4000`):

| Mode | Partition | `k / n` (Procs) | Delivered | Inner | Ordinary | Compensated | RolledBack | DeliveredTPS | MeanLat (s) | P95 (s) | Cross% | Comm (KB) | Storage (KB) | Conserved / Agreed |
| :--- | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| **`nm`** | `hash` | 2 / 4 (13) | 16/16 | 14 | 2 | 0 | 0 | 1.126 | 0.743 | 2.298 | 12.5% | 804.5 | 2,305.6 | `true` / `true` |
| **`mm`** | `hash` | 2 / 4 (13) | 14/16 | 11 | 3 | 0 | 2 | 0.673 | 0.812 | 2.097 | 31.2% | 1,631.0 | 4,097.6 | `true` / `true` |
| **`rfchain`** | `hash` | 2 / 4 (13) | 16/16 | 13 | 2 | 1 | 0 | 0.855 | 1.211 | 6.997 | 18.8% | 1,265.2 | 2,305.6 | `true` / `true` |
| **`rfchain`** | `clpa` | 2 / 4 (13) | 16/16 | 14 | 1 | 1 | 0 | 0.788 | 1.080 | 6.898 | 12.5% | 1,062.7 | 3,201.6 | `true` / `true` |
| **`rfchain`** | `hash` | 3 / 4 (17) | 12/12 | 2 | 5 | 5 | 0 | 0.417 | 2.957 | 6.596 | 83.3% | 3,484.6 | 5,890.2 | `true` / `true` |

*(Exact TPS and latency vary with CPU/disk speed and random workload cross-shard ratio.)*

---

## 8. Troubleshooting

- **`go: command not found`:** Reopen PowerShell after installing Go or add `C:\Program Files\Go\bin` to `PATH`.
- **Port in use / leftover nodes:** Pass a different `-PortBase` (e.g. `-PortBase 38000`) or clean up leftover processes:
  ```powershell
  Get-Process consensusnode, supervisor -ErrorAction SilentlyContinue | Stop-Process -Force
  ```
- **Honest `nm` transactions timing out:** Raise `-TimeoutMs` (e.g. `4000`–`6000`) on slower disks so 3 PBFT hops finish before the deadline.
- **High CPU usage:** Keep `-Shards 2 -NodesPerShard 4 -TxCount 12 -Concurrency 4`.
- **JSON/YAML BOM errors on PowerShell 5.1:** Always write custom `ip_table.json` and `config.yaml` as UTF-8 **without** BOM (handled automatically by `scripts/run_rfchain.ps1`).

---

## References & Attribution

- **BlockEmulator-X:** HuangLab-SYSU, [github.com/HuangLab-SYSU/block-emulator-x](https://github.com/HuangLab-SYSU/block-emulator-x) (MIT License — see [LICENSE](LICENSE) and [UPSTREAM_README.md](UPSTREAM_README.md)).
- **HardcodedRFchain (Standalone Reference):** [github.com/ShariarAlamTasfi/HardcodedRFchain](https://github.com/ShariarAlamTasfi/HardcodedRFchain).
- **BrokerChain:** H. Huang et al., *"BrokerChain: A Cross-Shard Blockchain Protocol for Account/Balance-based State Sharding,"* IEEE INFOCOM 2022.
- **RF-Chain:** J. Ma et al., *"RF-Chain: A rollback-free inter-shard transaction processing scheme against malicious brokers,"* Peer-to-Peer Networking and Applications, 2026 (`doi:10.1007/s12083-026-02204-y`).
- **CLPA:** C. Li et al., *"Achieving Scalability and Load Balance across Blockchain Shards for State Sharding,"* IEEE SRDS 2022.
