param(
    [Parameter(Mandatory = $true)][string]$OutputCsv,
    [Parameter(Mandatory = $true)][string]$StopFile
)
$ErrorActionPreference = 'Stop'
New-Item -ItemType Directory -Force -Path (Split-Path $OutputCsv -Parent) | Out-Null
'utc,available_gib,committed_gib,limit_gib,headroom_gib,wsl_private_gib' | Set-Content -Encoding ASCII $OutputCsv
while (-not (Test-Path -LiteralPath $StopFile)) {
    $memory = Get-CimInstance Win32_PerfFormattedData_PerfOS_Memory
    $wslMemory = (Get-Process -Name 'vmmemWSL' -ErrorAction SilentlyContinue | Measure-Object PrivateMemorySize64 -Sum).Sum
    $values = [object[]]@(
        [DateTime]::UtcNow.ToString('o'), ($memory.AvailableMBytes/1024),
        ($memory.CommittedBytes/1GB), ($memory.CommitLimit/1GB),
        (($memory.CommitLimit-$memory.CommittedBytes)/1GB), ($wslMemory/1GB)
    )
    [string]::Format([Globalization.CultureInfo]::InvariantCulture,
        '{0},{1:F2},{2:F2},{3:F2},{4:F2},{5:F2}', $values) | Add-Content -Encoding ASCII $OutputCsv
    Start-Sleep -Seconds 5
}
