$ErrorActionPreference = 'Stop'
Set-Location $PSScriptRoot
$ids = [System.Collections.Generic.List[string]]::new()
$replayIds = [System.Collections.Generic.List[string]]::new()
function Invoke-StorageTrial([int]$Count,[string]$Variant,[string]$Scenario='normal',[bool]$Rebuild=$false) {
    $log = "trial-$($ids.Count)-$Variant.log"
    node run.js $Count $Variant $Scenario G burst > $log
    if ($LASTEXITCODE) { throw "Check $log" }
    $id = (Get-Content $log -First 1).Trim()
    $ids.Add($id)
    if ($Rebuild) { $replayIds.Add($id) }
    Write-Host "$Variant $Count $Scenario $id"
}
node tests.js
if ($LASTEXITCODE) { throw 'Message engine' }
node group-test.js
if ($LASTEXITCODE) { throw 'Group rollback' }
node recovery.js
if ($LASTEXITCODE) { throw 'Store recovery' }
foreach ($v in 'A','B','C','D','E','F','G','H','I') { Invoke-StorageTrial 10000 $v }
foreach ($v in 'A','E','I') { Invoke-StorageTrial 100000 $v normal ($v -eq 'E') }
foreach ($v in 'I','E','A') { Invoke-StorageTrial 100000 $v }
Invoke-StorageTrial 10000 I fault $true
Invoke-StorageTrial 100 E fault $true
Invoke-StorageTrial 10000 J
Invoke-StorageTrial 100000 J
Invoke-StorageTrial 100000 J
Invoke-StorageTrial 100000 J fault
node replay.js @replayIds
if ($LASTEXITCODE) { throw 'Replay failed' }
node report.js @ids
if ($LASTEXITCODE) { throw 'Storage audit failed' }
