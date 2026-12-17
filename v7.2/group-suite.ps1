$ErrorActionPreference = 'Stop'
Set-Location $PSScriptRoot
$ids = [System.Collections.Generic.List[string]]::new()
function Invoke-CommitTrial([int]$Count, [string]$Arm) {
    $speed = if ($Count -eq 10000) { 'burst' } else { 'standard' }
    $log = "commit-$Count-$Arm.log"
    node run.js $Count C normal G $speed 0 $Arm > $log
    if ($LASTEXITCODE) { throw "Check $log" }
    $runId = (Get-Content $log -First 1).Trim()
    $ids.Add($runId)
    Write-Host "$Arm $Count $runId"
}
node group-test.js
if ($LASTEXITCODE) { throw 'Rollback check failed' }
foreach ($arm in 'base','wide','group','joint','all','row') {
    Invoke-CommitTrial 100000 $arm
}
foreach ($arm in 'all','joint','group','wide','base','row') {
    Invoke-CommitTrial 10000 $arm
}
node group-report.js @ids
if ($LASTEXITCODE) { throw 'Audit failed' }

node group-fixed.js
if ($LASTEXITCODE) { throw "Fixed batch comparison failed" }
