# Veyra tap-to-playback measurement (Windows x64). No account, no cookies, no sign-in.
# Compares "base" (original app) and "fix" (speedup branch) on THIS machine, alternating runs.
# Each run: starts the real app services, searches YouTube anonymously, presses Play on the first result,
# and records milliseconds until playback state is PLAYING (audio output is silent). Output: results\results.txt
param([switch]$SelfCheck, [int]$Rounds = 6)
$ErrorActionPreference = 'Continue'
$root = Split-Path -Parent $MyInvocation.MyCommand.Path
$java = Join-Path $root 'jre\bin\java.exe'
$resDir = Join-Path $root 'results'
New-Item -ItemType Directory -Force -Path $resDir | Out-Null
if (-not (Test-Path $java)) { Write-Host "jre\bin\java.exe missing"; exit 1 }

function Run-Bench($variant, $dataDir, $outFile, $delayMs, $prepare, $logFile, $mode) {
  $app = Join-Path $root "$variant\Veyra\app"
  $env:VEYRA_BENCH_DIR = $dataDir
  $env:VEYRA_BENCH_OUT = $outFile
  $env:VEYRA_BENCH_TAP_DELAY_MS = "$delayMs"
  if ($prepare) { $env:VEYRA_BENCH_PREPARE = '1' } else { Remove-Item Env:VEYRA_BENCH_PREPARE -ErrorAction SilentlyContinue }
  $args = "-cp `"$app\*`" dev.veyra.desktop.TapBenchKt"
  $p = Start-Process -FilePath $java -ArgumentList $args -NoNewWindow -PassThru -RedirectStandardOutput $logFile -RedirectStandardError "$logFile.err"
  if (-not $p.WaitForExit(240000)) { $p.Kill(); Add-Content $outFile "{`"error`":`"timeout`",`"variant`":`"$variant`"}" }
}

if ($SelfCheck) {
  # No YouTube traffic: checks the JRE and that both app builds load (the bench exits at once for lack of a data dir).
  & $java -version 2>&1 | ForEach-Object { Write-Host $_ }
  foreach ($v in 'base','fix') {
    $app = Join-Path $root "$v\Veyra\app"
    Remove-Item Env:VEYRA_BENCH_DIR -ErrorAction SilentlyContinue
    $o = & $java -cp "$app\*" dev.veyra.desktop.TapBenchKt 2>&1 | Out-String
    if ($o -match 'VEYRA_BENCH_DIR') { Write-Host "$v : loads OK (stopped as expected: no data dir)" } else { Write-Host "$v : UNEXPECTED: $o" }
  }
  exit 0
}

$os = (Get-CimInstance Win32_OperatingSystem)
$cpu = (Get-CimInstance Win32_Processor | Select-Object -First 1)
$sound = (Get-CimInstance Win32_SoundDevice | Select-Object -ExpandProperty Name) -join '; '
$hostInfo = @(
  "started: $(Get-Date -Format s)",
  "os: $($os.Caption) $($os.Version)",
  "cpu: $($cpu.Name) cores=$($cpu.NumberOfLogicalProcessors)",
  "ram_gb: $([math]::Round($os.TotalVisibleMemorySize/1MB,1))",
  "sound: $sound",
  "rounds: $Rounds"
)
$hostInfo | ForEach-Object { Write-Host $_ }

foreach ($v in 'base','fix') { New-Item -ItemType Directory -Force -Path (Join-Path $root "data-$v") | Out-Null }
Write-Host "Step 1/2: first-time setup for each build (downloads helper tools, about 1 minute each)"
foreach ($v in 'base','fix') {
  Run-Bench $v (Join-Path $root "data-$v") (Join-Path $resDir "setup-$v.jsonl") 1500 $true (Join-Path $resDir "setup-$v.log") 'tap'
}
Write-Host "Step 2/2: $Rounds rounds, base and fix alternating"
for ($i = 1; $i -le $Rounds; $i++) {
  $delay = if ($i -le ($Rounds - 2)) { 3000 } else { 15000 }
  foreach ($v in 'base','fix') {
    Write-Host "round $i $v (wait $delay ms before tap)"
    Run-Bench $v (Join-Path $root "data-$v") (Join-Path $resDir "tap-$v.jsonl") $delay $false (Join-Path $resDir "run-$v-$i.log") 'tap'
  }
}

function Med($xs) { if ($xs.Count -eq 0) { return 'n/a' }; $s = $xs | Sort-Object; $s[[int][math]::Floor(($s.Count - 1) / 2)] }
$summary = @()
foreach ($v in 'base','fix') {
  $f = Join-Path $resDir "tap-$v.jsonl"
  $rows = if (Test-Path $f) { Get-Content $f | ForEach-Object { try { $_ | ConvertFrom-Json } catch { $null } } | Where-Object { $_ } } else { @() }
  $ok = @($rows | Where-Object { $_.tapToPlayingMs -ne $null } | ForEach-Object { [int]$_.tapToPlayingMs })
  $fail = @($rows | Where-Object { $_.tapToPlayingMs -eq $null } | ForEach-Object { "$($_.failure)$($_.error)" })
  $summary += "$v : runs=$($rows.Count) playing=$($ok.Count) median_tapToPlayingMs=$(Med $ok) all=[$($ok -join ',')] failures=[$($fail -join ',')]"
}
$all = @()
$all += $hostInfo
$all += "--- summary ---"
$all += $summary
foreach ($v in 'base','fix') {
  $all += "--- raw $v setup ---"; if (Test-Path (Join-Path $resDir "setup-$v.jsonl")) { $all += Get-Content (Join-Path $resDir "setup-$v.jsonl") }
  $all += "--- raw $v taps ---"; if (Test-Path (Join-Path $resDir "tap-$v.jsonl")) { $all += Get-Content (Join-Path $resDir "tap-$v.jsonl") }
}
$all | Set-Content -Encoding UTF8 (Join-Path $resDir 'results.txt')
Write-Host ""; $summary | ForEach-Object { Write-Host $_ }
Write-Host "Results file: $(Join-Path $resDir 'results.txt')"
