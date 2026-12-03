param(
    [string]$Results = (Join-Path $PSScriptRoot 'results/run-20261202'),
    [string]$Reference = (Join-Path $PSScriptRoot 'reference-g3.csv'),
    [string]$StartDate,
    [string]$EndDate,
    [switch]$NoWrite
)
$ErrorActionPreference = 'Stop'
function IsoDate([string]$Value) {
    return [datetime]::ParseExact($Value, 'yyyy-MM-dd', [cultureinfo]::InvariantCulture)
}
function SumField($Rows, [string]$Field) {
    return [long](($Rows | ForEach-Object { [long]$_.$Field } | Measure-Object -Sum).Sum)
}
function Cells([string]$Line) { return @($Line.Split('|') | ForEach-Object { $_.Trim() }) }
$configPath = Join-Path $Results 'run-config.json'
$legacy = -not (Test-Path $configPath)
if ($legacy) {
    if (-not $StartDate -or -not $EndDate) { throw 'Historical logs require explicit -StartDate and -EndDate (exclusive).' }
    $config = @{ start = $StartDate; end = $EndDate }
} else {
    $config = Get-Content $configPath -Raw | ConvertFrom-Json
    if ($config.format_version -ne 2) { throw 'Unsupported run format.' }
    if (($StartDate -and $StartDate -ne $config.start) -or ($EndDate -and $EndDate -ne $config.end)) {
        throw 'Date arguments disagree with the run metadata.'
    }
}
$start = IsoDate $config.start
$end = IsoDate $config.end
if ($end -le $start) { throw 'End must be after start.' }
# Reference comes from a different member/report, never from this run's logs.
$referenceRows = @(Import-Csv $Reference | Where-Object { (IsoDate $_.date) -ge $start -and (IsoDate $_.date) -lt $end })
if ($referenceRows.Count -ne ($end - $start).Days -or
    @($referenceRows.date | Sort-Object -Unique).Count -ne $referenceRows.Count) {
    throw 'Independent reference must contain exactly one row per selected UTC day.'
}
$expectedEvents = SumField $referenceRows 'valid_unique'
if ($expectedEvents -le 0) { throw 'Expected a nonempty reference cohort.' }
$steps = @(Import-Csv (Join-Path $Results 'steps.csv'))
$requiredSteps = @('g1', 'g2', 'download', 'parse', 'quality', 'serving-deploy', 'g4', 'g5', 'reconcile',
    '01_daily_overview', '02_repo_actors', '03_hourly_activity', '04_push_concentration', '05_merged_prs')
if ($legacy) { $requiredSteps += 'benchmark' } else {
    if ($config.benchmark_submissions -ne 3) { throw 'Expected three independent submissions.' }
    $requiredSteps += @('benchmark-1', 'benchmark-2', 'benchmark-3')
}
if (@($requiredSteps | Where-Object { $_ -notin $steps.step }).Count -or
    @($steps | Where-Object { [int]$_.exit_code -ne 0 }).Count) { throw 'Required execution step missing or failed.' }
$metrics = @(Get-Content (Join-Path $Results 'parse-driver.log') |
    Where-Object { $_.StartsWith('METRICS ') } | ForEach-Object { $_.Substring(8) | ConvertFrom-Json })
if ($metrics.Count -ne $referenceRows.Count -or @($metrics.date | Sort-Object -Unique).Count -ne $metrics.Count) {
    throw 'Parser must report each reference day exactly once.'
}
foreach ($row in $referenceRows) {
    if ([long]$row.raw_lines -ne ([long]$row.valid_unique + [long]$row.rejected + [long]$row.duplicates)) {
        throw "Invalid reference accounting on $($row.date)."
    }
    $actual = @($metrics | Where-Object { $_.date -eq $row.date })
    if ($actual.Count -ne 1) { throw "Missing parser day $($row.date)." }
    $rejected = [long](($actual[0].rejected.PSObject.Properties.Value | Measure-Object -Sum).Sum)
    if ([long]$actual[0].raw_lines -ne [long]$row.raw_lines -or
        [long]$actual[0].valid_unique -ne [long]$row.valid_unique -or
        [long]$actual[0].duplicates_in_batch -ne [long]$row.duplicates -or $rejected -ne [long]$row.rejected) {
        throw "Parser differs from independent reference on $($row.date)."
    }
}
$benchFiles = if ($legacy) { @(Join-Path $Results 'benchmark-driver.log') } else {
    @(1..3 | ForEach-Object { Join-Path $Results "benchmark-$_-driver.log" })
}
$bench = @(foreach ($file in $benchFiles) {
    $entries = @(Get-Content $file | Where-Object { $_.StartsWith('BENCH {') } |
        ForEach-Object { $_.Substring(6) | ConvertFrom-Json })
    if (-not $legacy -and ($entries.Count -ne 1 -or $entries[0].iteration -ne 0)) {
        throw 'Each submission must contain exactly one benchmark iteration.'
    }
    $entries
})
if ($bench.Count -ne 3 -or @($bench.checksum | Sort-Object -Unique).Count -ne 1 -or
    @($bench.result_rows | Sort-Object -Unique).Count -ne 1 -or
    @($bench | Where-Object { $_.input_rows -ne $expectedEvents }).Count) { throw 'Benchmark results are inconsistent.' }
$reconciled = @(Get-Content (Join-Path $Results 'reconcile.log') | Where-Object { $_ -match '^\s*true\s*\|' })
if ($reconciled.Count -ne 1) { throw 'Trino reconciliation failed.' }
$cohort = Cells $reconciled[0]
if ($legacy) {
    # Historical format has no repo-month count; valid only within one month.
    if ($start.ToString('yyyy-MM') -ne $end.AddDays(-1).ToString('yyyy-MM')) {
        throw 'Historical reconciliation cannot validate more than one month.'
    }
    $repoMonthGroups = [long]$cohort[2]
} else { $repoMonthGroups = [long]$cohort[4] }
if ([long]$cohort[1] -ne $expectedEvents -or $repoMonthGroups -ne $bench[0].result_rows) {
    throw 'Spark/Trino repo-month groups or independent event reference disagree.'
}
$dailyRows = @(Get-Content (Join-Path $Results '01_daily_overview.log') | Where-Object { $_ -match '^\s*\d{4}-\d{2}-\d{2}\s*\|' })
foreach ($row in $referenceRows) {
    $dayRows = @($dailyRows | Where-Object { (Cells $_)[0] -eq $row.date })
    $total = ($dayRows | ForEach-Object { [long](Cells $_)[2] } | Measure-Object -Sum).Sum
    if ($total -ne [long]$row.valid_unique) { throw "Daily SQL count differs on $($row.date)." }
}
if (@($dailyRows | Where-Object { (Cells $_)[0] -notin $referenceRows.date }).Count) { throw 'Daily SQL contains an unexpected day.' }
$hourPattern = if ($legacy) { '^\s*\d+\s*\|' } else { '^\s*\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}' }
$hourRows = @(Get-Content (Join-Path $Results '03_hourly_activity.log') | Where-Object { $_ -match $hourPattern })
if (($hourRows | ForEach-Object { [long](Cells $_)[2] } | Measure-Object -Sum).Sum -ne $expectedEvents) {
    throw 'Hourly SQL total differs from the independent reference.'
}
if (-not $legacy) {
    foreach ($row in $referenceRows) {
        $dayHours = @($hourRows | Where-Object { (Cells $_)[0].Substring(0, 10) -eq $row.date })
        if (($dayHours | ForEach-Object { [long](Cells $_)[2] } | Measure-Object -Sum).Sum -ne [long]$row.valid_unique) {
            throw "Hourly SQL count differs on $($row.date)."
        }
    }
}
$concentration = @(Get-Content (Join-Path $Results '04_push_concentration.log') | Where-Object { $_ -match '^\s*\d+\s*\|' })
if ($concentration.Count -gt 50) { throw 'Query 04 exceeds its row limit.' }
foreach ($line in $concentration) {
    $cells = Cells $line
    $minActors = if ($legacy) { 1 } else { 3 }
    if ([long]$cells[2] -lt 20 -or [long]$cells[3] -lt $minActors -or
        [long]$cells[4] -lt 1 -or [long]$cells[4] -gt [long]$cells[3]) { throw 'Invalid push concentration result.' }
}
$summary = [ordered]@{
    verification = 'PASS'; start = $config.start; end = $config.end
    reference = (Split-Path $Reference -Leaf); successful_steps = $steps.Count
    events = [long]$cohort[1]; repos = [long]$cohort[2]; actors = [long]$cohort[3]
    repo_month_groups = $repoMonthGroups; benchmark_iterations = $bench.Count
    independent_submissions = -not $legacy; benchmark_checksum = $bench[0].checksum
    daily_type_rows = $dailyRows.Count; hourly_rows = $hourRows.Count
}
if (-not $NoWrite) {
    $bench | Export-Csv -NoTypeInformation -Encoding UTF8 (Join-Path $Results 'benchmark.csv')
    $summary | ConvertTo-Json | Set-Content -Encoding UTF8 (Join-Path $Results 'verification.json')
}
$summary | ConvertTo-Json
'RESULT_VERIFICATION_PASS'
