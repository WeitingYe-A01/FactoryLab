$ErrorActionPreference='Stop'
Set-Location $PSScriptRoot
Add-Type -Path "$PSScriptRoot\Gateway.cs"
[Gateway]::Run($args[0],[int]$args[1]).GetAwaiter().GetResult()
