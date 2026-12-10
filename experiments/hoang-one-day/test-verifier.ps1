# Synthetic contract tests only; these files are not measurements or pipeline logs.
$ErrorActionPreference = 'Stop'
$temp = Join-Path ([IO.Path]::GetTempPath()) ('hoang-verifier-' + [guid]::NewGuid().ToString('N'))
New-Item -ItemType Directory $temp | Out-Null
function WriteFixture([string]$Name, [string]$Content) {
    Set-Content -LiteralPath (Join-Path $temp $Name) -Value $Content -Encoding UTF8
}
function Verify {
    & (Join-Path $PSScriptRoot 'verify-results.ps1') -Results $temp -Reference (Join-Path $temp 'reference.csv') -NoWrite
}
function MustFail([string]$Name, [string]$Message) {
    $failed = $false
    try { Verify | Out-Null } catch {
        if ($_.Exception.Message -notlike "*$Message*") { throw }
        $failed = $true
    }
    if (-not $failed) { throw "Verifier accepted invalid fixture: $Name" }
    "PASS: rejects $Name"
}
try {
    WriteFixture 'run-config.json' '{"format_version":2,"start":"2024-01-31","end":"2024-02-02","benchmark_submissions":3}'
    WriteFixture 'reference.csv' "date,raw_lines,rejected,duplicates,valid_unique`n2024-01-31,1,0,0,1`n2024-02-01,2,0,0,2"
    $names = @('g1','g2','download','parse','quality','benchmark-1','benchmark-2','benchmark-3',
        'serving-deploy','g4','g5','reconcile','01_daily_overview','02_repo_actors',
        '03_hourly_activity','04_push_concentration','05_merged_prs')
    WriteFixture 'steps.csv' ("step,exit_code`n" + (($names | ForEach-Object { "$_,0" }) -join "`n"))
    WriteFixture 'parse-driver.log' (@(
        'METRICS {"date":"2024-01-31","raw_lines":1,"valid_unique":1,"rejected":{},"duplicates_in_batch":0}',
        'METRICS {"date":"2024-02-01","raw_lines":2,"valid_unique":2,"rejected":{},"duplicates_in_batch":0}'
    ) -join "`n")
    foreach ($run in 1..3) {
        WriteFixture "benchmark-$run-driver.log" 'BENCH {"iteration":0,"input_rows":3,"result_rows":3,"checksum":42}'
    }
    WriteFixture 'reconcile.log' 'true | 3 | 2 | 2 | 3'
    WriteFixture '01_daily_overview.log' "2024-01-31 | PushEvent | 1 | 1 | 1`n2024-02-01 | PushEvent | 2 | 2 | 2"
    WriteFixture '03_hourly_activity.log' "2024-01-31 23:00:00.000 | PushEvent | 1 | 0 | 0`n2024-02-01 00:00:00.000 | PushEvent | 2 | 0 | 0"
    WriteFixture '04_push_concentration.log' '(0 rows)'
    Verify | Out-Null
    'PASS: accepts two months with 2 repos and 3 repo-month groups'
    WriteFixture 'reconcile.log' 'true | 3 | 2 | 2 | 2'
    MustFail 'distinct repo used as repo-month count' 'repo-month groups'
    WriteFixture 'reconcile.log' 'true | 3 | 2 | 2 | 3'
    WriteFixture 'reference.csv' "date,raw_lines,rejected,duplicates,valid_unique`n2024-01-31,9,0,0,9`n2024-02-01,2,0,0,2"
    MustFail 'disagreement with independent reference' 'independent reference'
    WriteFixture 'reference.csv' "date,raw_lines,rejected,duplicates,valid_unique`n2024-01-31,1,0,0,1`n2024-02-01,2,0,0,2"
    WriteFixture '04_push_concentration.log' '1 | test/repo | 20 | 2 | 1'
    MustFail 'fewer than three actors' 'push concentration'
    WriteFixture '04_push_concentration.log' '(0 rows)'
    WriteFixture 'benchmark-2-driver.log' 'BENCH {"iteration":1,"input_rows":3,"result_rows":3,"checksum":42}'
    MustFail 'warm iteration presented as independent submission' 'one benchmark iteration'
    WriteFixture 'benchmark-2-driver.log' 'BENCH {"iteration":0,"input_rows":3,"result_rows":3,"checksum":42}'
    WriteFixture 'reference.csv' "date,raw_lines,rejected,duplicates,valid_unique`n2024-01-31,1,0,0,1"
    MustFail 'incomplete reference range' 'exactly one row'
    'VERIFIER_CONTRACT_TESTS_PASS'
} finally {
    # Flat, newly-created fixture directory: remove only these temporary files.
    Get-ChildItem -LiteralPath $temp -File | ForEach-Object { Remove-Item -LiteralPath $_.FullName }
    Remove-Item -LiteralPath $temp
}
