$ErrorActionPreference = 'Stop'
Set-Location $PSScriptRoot
$ids = [System.Collections.Generic.List[string]]::new()
function Invoke-AssemblyTrial([int]$Count, [string]$Scenario, [string]$Profile, [string]$Speed) {
    $log = "trial-$Count-$Scenario-$Profile-$Speed.log"
    node run.js $Count C $Scenario $Profile $Speed > $log
    if ($LASTEXITCODE) { throw "Failed $log" }
    $runId = (Get-Content $log -First 1).Trim()
    $ids.Add($runId)
    Write-Host "$Profile $Scenario $Count $Speed $runId"
}
node tests.js
if ($LASTEXITCODE) { throw 'Engine regression' }
foreach ($profile in 'A','B','C','D','E','F','G') {
    Invoke-AssemblyTrial 10000 normal $profile burst
}
foreach ($profile in 'A','G') {
    Invoke-AssemblyTrial 100000 normal $profile standard
    Invoke-AssemblyTrial 100000 fault $profile standard
}
Invoke-AssemblyTrial 10000 normal G standard
Invoke-AssemblyTrial 100 fault G standard
Invoke-AssemblyTrial 100000 normal G paced
node report.js @ids
if ($LASTEXITCODE) { throw 'Report audit' }
