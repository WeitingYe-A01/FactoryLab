Set-Location $PSScriptRoot
New-Item -ItemType Directory -Force cache | Out-Null
if(Get-NetTCPConnection -State Listen -LocalPort 18600,18601,18602,18603 -ErrorAction SilentlyContinue){throw 'FactoryLab V2 ports in use'}
if(-not (Get-NetTCPConnection -State Listen -LocalPort 18679 -ErrorAction SilentlyContinue)){
 Start-Process -FilePath (Get-Command memurai.exe).Source -WorkingDirectory $PSScriptRoot -ArgumentList 'cache.conf' -WindowStyle Hidden
 Start-Sleep -Seconds 2
}
node seed.js
if($LASTEXITCODE){throw 'seed failed'}
node publish.js
if($LASTEXITCODE){throw 'snapshot failed'}
Start-Process -FilePath (Get-Command node.exe).Source -ArgumentList 'server.js' -WorkingDirectory $PSScriptRoot -WindowStyle Hidden -RedirectStandardOutput "$PSScriptRoot\server.log" -RedirectStandardError "$PSScriptRoot\error.log"
