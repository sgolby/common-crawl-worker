# build.ps1 - build the worker and the web UI for local use on Windows.
# Output goes to .\bin
$ErrorActionPreference = 'Stop'
Set-Location $PSScriptRoot
New-Item -ItemType Directory -Force -Path .\bin | Out-Null
go build -o .\bin\common-crawl-worker.exe .\common-crawl\cmd\common-crawl-worker
go build -o .\bin\common-crawl-appbite.exe .\web
Write-Host 'built into .\bin'
