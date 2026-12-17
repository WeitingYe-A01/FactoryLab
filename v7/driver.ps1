$ErrorActionPreference="Stop"
Add-Type -Path "$PSScriptRoot/Driver.cs"
[Gateway]::Run().GetAwaiter().GetResult()
