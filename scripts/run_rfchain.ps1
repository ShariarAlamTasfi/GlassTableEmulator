param(
    [switch]$NonInteractive,
    [ValidateSet("rfchain", "nm", "mm", "compare")]
    [string]$Mode = "compare",
    [ValidateSet("hash", "clpa", "both")]
    [string]$Partition = "hash",
    [int]$Shards = 2,
    [int]$NodesPerShard = 4,
    [int]$Brokers = 3,
    [int]$TxCount = 20,
    [int]$FaultRate = 50,
    [int]$BatchSize = 8,
    [int]$Concurrency = 8,
    [int]$AccountNum = 0,
    [int]$TimeoutMs = 4000,
    [int]$BlockIntervalMs = 200,
    [string]$CsvPath = "",
    [int]$PortBase = 34000,
    [int]$MaxWaitSec = 180
)

$ErrorActionPreference = "Stop"

$RepoRoot = (Resolve-Path (Join-Path $PSScriptRoot "..")).Path
$GoBin = (Get-Command go -ErrorAction SilentlyContinue)
if (-not $GoBin) {
    if (Test-Path "C:\Program Files\Go\bin\go.exe") {
        $env:Path = "C:\Program Files\Go\bin;" + $env:Path
        $GoBin = Get-Command go
    } else {
        throw "Go compiler not found on PATH."
    }
}

function Read-Default([string]$Prompt, [string]$Default) {
    if ($NonInteractive) { return $Default }
    $ans = Read-Host "$Prompt [$Default]"
    if ([string]::IsNullOrWhiteSpace($ans)) { return $Default }
    return $ans.Trim()
}

if (-not $NonInteractive) {
    Write-Host "========================================================================" -ForegroundColor Cyan
    Write-Host "   RF-CHAIN ON BLOCK-EMULATOR-X (Real gRPC + PBFT + Ed25519)" -ForegroundColor Cyan
    Write-Host "========================================================================" -ForegroundColor Cyan
    $Mode            = Read-Default "Mode (rfchain / nm / mm / compare)" $Mode
    $Partition       = Read-Default "Partition (hash / clpa / both)" $Partition
    $Shards          = [int](Read-Default "Number of TX shards k (2-8 recommended)" "$Shards")
    $NodesPerShard   = [int](Read-Default "Nodes per shard n (4, 7, 10...)" "$NodesPerShard")
    $Brokers         = [int](Read-Default "Number of brokers bs (1-10)" "$Brokers")
    $TxCount         = [int](Read-Default "Number of transactions" "$TxCount")
    $FaultRate       = [int](Read-Default "Malicious tx ratio alpha % (0-100)" "$FaultRate")
    $BatchSize       = [int](Read-Default "Max txs per PBFT block" "$BatchSize")
    $Concurrency     = [int](Read-Default "Wave concurrency" "$Concurrency")
    $TimeoutMs       = [int](Read-Default "Timeout deadline (ms)" "$TimeoutMs")
    $CsvPath         = Read-Default "Optional 9-col CSV path (Enter = random_source)" $CsvPath
}

$Modes = if ($Mode -eq "compare") { @("nm", "mm", "rfchain") } else { @($Mode) }
$Parts = if ($Partition -eq "both") { @("hash", "clpa") } else { @($Partition) }

$SessionDir = Join-Path $RepoRoot ("exp\rf-session-" + (Get-Date -Format "yyyyMMdd-HHmmss"))
$BinDir = Join-Path $SessionDir "bin"
New-Item -ItemType Directory -Force -Path $BinDir | Out-Null

$NodeExe = Join-Path $BinDir "consensusnode.exe"
$SupExe  = Join-Path $BinDir "supervisor.exe"

Write-Host "[1/2] Building consensusnode.exe and supervisor.exe ..." -ForegroundColor Yellow
Push-Location $RepoRoot
try {
    & $GoBin.Source build -o $NodeExe ./cmd/consensusnode
    if ($LASTEXITCODE -ne 0) { throw "consensusnode build failed" }
    & $GoBin.Source build -o $SupExe ./cmd/supervisor
    if ($LASTEXITCODE -ne 0) { throw "supervisor build failed" }
} finally {
    Pop-Location
}

$SummaryRows = @()
$RunIdx = 0

Write-Host "[2/2] Running real multi-process BlockEmulator-X simulations..." -ForegroundColor Yellow

foreach ($m in $Modes) {
    foreach ($p in $Parts) {
        $RunIdx++
        $Prefix = if ($p -eq "clpa") { "clpa" } else { "static" }
        $ConsensusType = switch ($m) {
            "nm"      { "${Prefix}_nm_broker" }
            "mm"      { "${Prefix}_mm_broker" }
            "rfchain" { "${Prefix}_rfchain" }
        }
        $RunName = "$m-$p-k$Shards-n$NodesPerShard-tx$TxCount"
        $RunDir = Join-Path $SessionDir $RunName
        New-Item -ItemType Directory -Force -Path $RunDir | Out-Null
        $RunDirFwd = $RunDir -replace '\\', '/'

        $IpMap = @{}
        $Base = $PortBase + ($RunIdx * 200)
        $MgrShard = $Shards
        for ($s = 0; $s -lt $Shards; $s++) {
            $sm = @{}
            for ($n = 0; $n -lt $NodesPerShard; $n++) {
                $sm["$n"] = "127.0.0.1:$($Base + $s * 20 + $n)"
            }
            $IpMap["$s"] = $sm
        }
        $mm = @{}
        for ($n = 0; $n -lt $NodesPerShard; $n++) {
            $mm["$n"] = "127.0.0.1:$($Base + $MgrShard * 20 + $n)"
        }
        $IpMap["$MgrShard"] = $mm
        $IpMap["2147483647"] = @{ "0" = "127.0.0.1:$($Base + 190)" }

        $Utf8NoBom = New-Object System.Text.UTF8Encoding($false)
        $IpTablePath = Join-Path $RunDir "ip_table.json"
        [System.IO.File]::WriteAllText($IpTablePath, ($IpMap | ConvertTo-Json -Depth 4), $Utf8NoBom)

        $TxSrcType = if ([string]::IsNullOrWhiteSpace($CsvPath)) { "random_source" } else { "rfchain_csv_source" }
        $CsvFwd = $CsvPath -replace '\\', '/'
        $EffFault = if ($m -eq "nm") { 0 } else { $FaultRate }
        $EffAccounts = if ($AccountNum -gt 0) { $AccountNum } else { [Math]::Max(24, 12 * $Shards) }

        $CfgYaml = @"
system:
  shard_num: $Shards
  node_num: $NodesPerShard
  limit: $BatchSize
  consensus_type: "$ConsensusType"
  log:
    log_dir: "$RunDirFwd/"
    log_level: "info"
  rfchain:
    enabled: true
    manager_shard_id: $MgrShard
    timeout_ms: $TimeoutMs
    initial_reputation: 10
    maximum_reputation: 100
    minimum_reputation: 1
    reward: 1
    penalty: 5
    broker_num: $Brokers
    broker_liquid: "1000000000"
    account_genesis: "10000000"
    account_num: $EffAccounts
    fault_rate: $EffFault
    fault_modes: [ "wrong_value", "wrong_receiver", "withhold" ]
    seed: 42
    wave_concurrency: $Concurrency
    enable_crypto_certs: true
    strict_conservation: true
    key_dir: "$RunDirFwd/rfkeys/"
consensus_node:
  blockchain:
    bloom_filter:
      bitset_len: 4096
      filter_hash_func: [ sha256, sha512, sha1 ]
    storage:
      block_storage_type: "bolt"
      trie_storage_type: "eth_level_db"
      bolt:
        file_path_dir: "$RunDirFwd/boltdb/"
      eth_storage:
        is_memory_db: false
        level_file_path_dir: "$RunDirFwd/trie_db/"
        old_state_root: ""
  tx_pool:
    type: "number"
  block_interval: $BlockIntervalMs
  block_record_dir: "$RunDirFwd/block_record/"
supervisor:
  tx_number: $TxCount
  tx_injection_speed: $TxCount
  result_output_dir: "$RunDirFwd/results/"
  epoch_duration: 5
  clpa_order_seed: 42
  tx_source:
    tx_source_type: "$TxSrcType"
    tx_source_file: "$CsvFwd"
    exclude_contract_txs: true
  broker_module:
    broker_file_path: "./pkg/broker/broker"
    broker_num: $Brokers
network:
  bandwidth: 1000000
  latency: 0
  communication_mode: "direct"
"@
        $CfgPath = Join-Path $RunDir "config.yaml"
        [System.IO.File]::WriteAllText($CfgPath, $CfgYaml, $Utf8NoBom)

        Write-Host "`n>>> STARTING: $RunName ($ConsensusType, $(($Shards+1)*$NodesPerShard + 1) procs)" -ForegroundColor Green
        $Procs = @()
        try {
            $AllShards = (0..($Shards - 1)) + @($MgrShard)
            foreach ($s in $AllShards) {
                for ($n = 0; $n -lt $NodesPerShard; $n++) {
                    $argStr = "-shard_id=$s -node_id=$n -config=`"$CfgPath`" -ip_table=`"$IpTablePath`""
                    $Procs += Start-Process -FilePath $NodeExe -ArgumentList $argStr -WorkingDirectory $RepoRoot -PassThru -WindowStyle Hidden
                }
            }
            $supArgs = "-shard_id=2147483647 -node_id=0 -config=`"$CfgPath`" -ip_table=`"$IpTablePath`""
            $SupProc = Start-Process -FilePath $SupExe -ArgumentList $supArgs -WorkingDirectory $RepoRoot -PassThru -WindowStyle Hidden
            $Procs += $SupProc

            $Deadline = (Get-Date).AddSeconds($MaxWaitSec)
            while (-not $SupProc.HasExited -and (Get-Date) -lt $Deadline) {
                Start-Sleep -Milliseconds 500
            }
            if (-not $SupProc.HasExited) {
                throw "Supervisor timed out after $MaxWaitSec seconds for $RunName"
            }
            Start-Sleep -Seconds 2
        } finally {
            foreach ($pr in $Procs) {
                if ($pr -and -not $pr.HasExited) {
                    Stop-Process -Id $pr.Id -Force -ErrorAction SilentlyContinue
                }
            }
        }

        $BriefCsv = Join-Path $RunDir "results\rfchain_stats_brief_info.csv"
        if (-not (Test-Path $BriefCsv)) {
            throw "Missing results file $BriefCsv"
        }
        $Row = Import-Csv -Path $BriefCsv | Select-Object -First 1
        $SummaryRows += $Row
        Write-Host ("  Delivered={0}/{1} Inner={2} Ordinary={3} Comp={4} Rollback={5} TPS={6} MeanLat={7}s P95={8}s Comm={9}KB Storage={10}KB Conserved={11} Agreed={12}" -f `
            $Row.Delivered, $Row.Total, $Row.Inner, $Row.Ordinary, $Row.Compensated, $Row.RolledBack, `
            $Row.DeliveredTPS, $Row.MeanLatSec, $Row.P95LatSec, $Row.CommKB, $Row.StorageKB, `
            $Row.ConservationOK, $Row.AllReplicasAgreed) -ForegroundColor White
    }
}

$SummaryPath = Join-Path $SessionDir "results_summary.csv"
$SummaryRows | Export-Csv -Path $SummaryPath -NoTypeInformation -Encoding UTF8
Write-Host "`n========================================================================" -ForegroundColor Cyan
Write-Host "   SESSION COMPLETE -> $SummaryPath" -ForegroundColor Cyan
Write-Host "========================================================================" -ForegroundColor Cyan
$SummaryRows | Format-Table Mode, Partition, Delivered, Ordinary, Compensated, RolledBack, DeliveredTPS, MeanLatSec, P95LatSec, CrossShardPct, CommKB, StorageKB, ConservationOK, AllReplicasAgreed -AutoSize
