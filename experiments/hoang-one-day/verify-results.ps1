param([string]$Results = (Join-Path $PSScriptRoot 'results/run-20261202'))
$ErrorActionPreference = 'Stop'
$steps = @(Import-Csv (Join-Path $Results 'steps.csv'))
$requiredSteps = @('g1', 'g2', 'download', 'parse', 'quality', 'benchmark',
    'serving-deploy', 'g4', 'g5', 'reconcile', '01_daily_overview',
    '02_repo_actors', '03_hourly_activity', '04_push_concentration', '05_merged_prs')
if (@($requiredSteps | Where-Object { $_ -notin $steps.step }).Count -ne 0 -or
    @($steps | Where-Object { [int]$_.exit_code -ne 0 }).Count -ne 0) {
    throw 'Expected every required execution step to succeed.'
}
$metricsLine = Get-Content (Join-Path $Results 'parse-driver.log') | Where-Object { $_.StartsWith('METRICS ') } | Select-Object -Last 1
if (-not $metricsLine) { throw 'Missing parser metrics.' }
$metrics = $metricsLine.Substring(8) | ConvertFrom-Json
if ($metrics.raw_lines -ne 5048176 -or $metrics.valid_unique -ne 5048176 -or
    $metrics.duplicates_in_batch -ne 0 -or @($metrics.rejected.PSObject.Properties).Count -ne 0) {
    throw 'Parser metrics do not match the G3 reference.'
}
$bench = @(Get-Content (Join-Path $Results 'benchmark-driver.log') |
    Where-Object { $_.StartsWith('BENCH {') } |
    ForEach-Object { $_.Substring(6) | ConvertFrom-Json })
if ($bench.Count -ne 3 -or @($bench.checksum | Sort-Object -Unique).Count -ne 1 -or
    @($bench.result_rows | Sort-Object -Unique).Count -ne 1 -or
    @($bench | Where-Object { $_.input_rows -ne 5048176 }).Count) {
    throw 'Benchmark iterations are inconsistent.'
}
$reconciled = Get-Content (Join-Path $Results 'reconcile.log') | Where-Object { $_ -match '^\s*true\s*\|' }
if (@($reconciled).Count -ne 1) { throw 'Trino reconciliation did not pass.' }
$cohort = $reconciled.Split('|') | ForEach-Object { $_.Trim() }
if ([long]$cohort[1] -ne 5048176 -or [long]$cohort[2] -ne $bench[0].result_rows) {
    throw 'Spark and Trino disagree on the one-month cohort.'
}
$typeCounts = @(Get-Content (Join-Path $Results '01_daily_overview.log') |
    Where-Object { $_ -match '^\s*2024-01-10\s*\|' } |
    ForEach-Object { [long]($_.Split('|')[2].Trim()) })
$hourRows = @(Get-Content (Join-Path $Results '03_hourly_activity.log') |
    Where-Object { $_ -match '^\s*\d+\s*\|' })
$hourCounts = @($hourRows | ForEach-Object { [long]($_.Split('|')[2].Trim()) })
if (($typeCounts | Measure-Object -Sum).Sum -ne 5048176 -or
    ($hourCounts | Measure-Object -Sum).Sum -ne 5048176 -or $hourRows.Count -ne 360) {
    throw 'Daily and hourly SQL totals do not reconcile.'
}
$concentration = @(Get-Content (Join-Path $Results '04_push_concentration.log') |
    Where-Object { $_ -match '^\s*\d+\s*\|' })
if ($concentration.Count -ne 50) { throw 'Expected 50 concentration result rows.' }
foreach ($line in $concentration) {
    $cells = $line.Split('|') | ForEach-Object { $_.Trim() }
    if ([long]$cells[2] -lt 20 -or [long]$cells[4] -lt 1 -or [long]$cells[4] -gt [long]$cells[3]) {
        throw 'Invalid push concentration result.'
    }
}
$bench | Export-Csv -NoTypeInformation -Encoding UTF8 (Join-Path $Results 'benchmark.csv')
[ordered]@{
    verification = 'PASS'
    successful_steps = $steps.Count
    events = [long]$cohort[1]
    repos = [long]$cohort[2]
    actors = [long]$cohort[3]
    benchmark_iterations = $bench.Count
    benchmark_checksum = $bench[0].checksum
    daily_type_rows = $typeCounts.Count
    hourly_rows = $hourRows.Count
} | ConvertTo-Json | Set-Content -Encoding UTF8 (Join-Path $Results 'verification.json')
'ONE_DAY_RESULT_VERIFICATION_PASS'
