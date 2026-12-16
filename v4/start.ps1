Set-Location $PSScriptRoot
if(!(Test-Path data\business.db)){node seed.js;if($LASTEXITCODE){throw 'seed failed'}}
if(Get-NetTCPConnection -State Listen -LocalPort 18800,18801,18802,18803,18804 -ErrorAction SilentlyContinue){throw 'Ports in use'}
Start-Process -FilePath (Get-Command node.exe).Source -ArgumentList 'server.js' -WorkingDirectory $PSScriptRoot -WindowStyle Hidden -RedirectStandardOutput "$PSScriptRoot\server.log" -RedirectStandardError "$PSScriptRoot\error.log"

