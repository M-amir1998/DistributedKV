# Local mirror of the Jenkins fast gates for Windows PowerShell.
# Usage: powershell -ExecutionPolicy Bypass -File scripts\ci\check.ps1
$ErrorActionPreference = 'Stop'
$env:GOTOOLCHAIN = 'local'
Set-Location (Join-Path $PSScriptRoot '..\..')

Write-Host '== go version'; go version
Write-Host '== go mod verify'; go mod verify; if (-not $?) { exit 1 }
Write-Host '== gofmt'
$unformatted = gofmt -l .
if ($unformatted) { Write-Host 'gofmt needed:'; $unformatted; exit 1 }
Write-Host '== go vet'; go vet ./...; if (-not $?) { exit 1 }
Write-Host '== go test'; go test -count=1 ./...; if (-not $?) { exit 1 }
Write-Host '== OK'
