# stop.ps1 - Shut down the web UI and the worker started by run.ps1.
# Run from anywhere; it finds them by process name.

$stopped = $false
foreach ($name in @('common-crawl-appbite', 'common-crawl-worker')) {
    $procs = Get-Process -Name $name -ErrorAction SilentlyContinue
    if ($procs) {
        $procs | Stop-Process -Force -ErrorAction SilentlyContinue
        Write-Host "$name stopped." -ForegroundColor Green
        $stopped = $true
    } else {
        Write-Host "$name not running."
    }
}
if (-not $stopped) {
    Write-Host "Nothing to stop."
}
