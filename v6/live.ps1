$ErrorActionPreference='Stop'
Set-Location $PSScriptRoot
Add-Type -Path @("$PSScriptRoot\Gateway.cs","$PSScriptRoot\Flow.cs")
[Gateway]::Live($args[0],[int]$args[1],$args[2] -eq 'fast').GetAwaiter().GetResult()
