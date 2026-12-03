# run.ps1 - Windows launcher. Builds the worker and the web UI, starts both, and opens
# the site in the browser. Lives in windows-desktop/, so it runs from the project root
# (which holds go.mod and .env). Push-Location + the finally/Pop-Location below put your
# shell back where it was afterwards, even on Ctrl+C.
#
#   cd windows-desktop
#   .\run.ps1          (or run.bat, which also gets past the script execution policy)
#
# The worker runs in its own minimized window. The web UI runs in this console; press
# Ctrl+C to stop it. stop.ps1 stops both.
$root = Split-Path $PSScriptRoot -Parent
Push-Location $root
try {
    $envPath = Join-Path $root '.env'
    if (-not (Test-Path $envPath)) {
        Write-Host ".env not found. Copy .env.example to .env and fill it in." -ForegroundColor Yellow
        exit 1
    }

    # The ports come from .env; the programs read the same file themselves.
    $envText = Get-Content $envPath -Raw
    function Get-EnvValue($name, $default) {
        if ($envText -match "(?m)^\s*$name\s*=\s*(.+?)\s*$") { return $Matches[1].Trim('"').Trim("'") }
        return $default
    }
    $webAddr = Get-EnvValue 'COMMON_CRAWL_WEB_ADDR' '127.0.0.1:8088'
    $apiAddr = Get-EnvValue 'COMMON_CRAWL_API_ADDR' ':8710'
    $webPort = [int]($webAddr -split ':')[-1]
    $apiPort = [int]($apiAddr -split ':')[-1]
    $webHost = ($webAddr -split ':')[0]
    if (-not $webHost) { $webHost = '127.0.0.1' }

    $workerExe = Join-Path $PSScriptRoot 'common-crawl-worker.exe'
    $webExe    = Join-Path $PSScriptRoot 'common-crawl-appbite.exe'

    # Windows will not overwrite a running exe, so stop any earlier copies first.
    Get-Process -Name 'common-crawl-worker', 'common-crawl-appbite' -ErrorAction SilentlyContinue | Stop-Process -Force
    foreach ($p in @($apiPort, $webPort)) {
        $old = Get-NetTCPConnection -LocalPort $p -State Listen -ErrorAction SilentlyContinue
        if ($old) { Stop-Process -Id $old.OwningProcess -Force }
    }

    Write-Host "Building..."
    go build -o $workerExe ./common-crawl/cmd/common-crawl-worker
    if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
    go build -o $webExe ./web
    if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }

    # Worker: detached, so this console stays with the web UI.
    Start-Process -FilePath $workerExe -WorkingDirectory $root -WindowStyle Minimized
    Write-Host "Worker started (control API on port $apiPort)."

    $deadline = (Get-Date).AddSeconds(15)
    $workerUp = $false
    while ((Get-Date) -lt $deadline) {
        Start-Sleep 1
        if (Get-NetTCPConnection -LocalPort $apiPort -State Listen -ErrorAction SilentlyContinue) { $workerUp = $true; break }
    }
    if (-not $workerUp) {
        Write-Host "The worker did not come up. Run .\common-crawl-worker.exe from the project root to see why." -ForegroundColor Yellow
    }

    # Poll for the web UI to be listening before opening the browser. If it fails to
    # start, the browser never opens.
    Start-Job -ScriptBlock {
        param($h, $p)
        $deadline = (Get-Date).AddSeconds(15)
        while ((Get-Date) -lt $deadline) {
            Start-Sleep 1
            if (Get-NetTCPConnection -LocalPort $p -State Listen -ErrorAction SilentlyContinue) {
                $url = "http://${h}:$p/"
                $chrome = 'C:\Program Files\Google\Chrome\Application\chrome.exe'
                if (Test-Path $chrome) { Start-Process $chrome -ArgumentList $url } else { Start-Process $url }
                break
            }
        }
    } -ArgumentList $webHost, $webPort | Out-Null

    Write-Host "Starting web UI on http://${webHost}:$webPort/ ..."
    & $webExe

    if ($LASTEXITCODE -ne 0) {
        Write-Host ""
        Write-Host "The web UI exited. Check .env: DB_* settings and COMMON_CRAWL_WEB_USER / COMMON_CRAWL_WEB_PASSWORD are required." -ForegroundColor Yellow
    }
}
finally {
    Pop-Location
}
