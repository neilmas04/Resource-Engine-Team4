param(
    [ValidateSet("native", "docker")]
    [string]$Mode = "native"
)

$ErrorActionPreference = "Stop"
Set-Location $PSScriptRoot

foreach ($bin in @("workload_runner.exe", "worker.exe", "master.exe")) {
    if (-not (Test-Path (Join-Path $PSScriptRoot $bin))) {
        Write-Error "$bin not found. Run 'make' in MSYS2 UCRT64 first."
    }
}

$workerArgsBase = if ($Mode -eq "docker") { @("--mode", "docker") } else { @() }
$workers = @()

try {
    foreach ($pair in @(@(9001, 1), @(9002, 2), @(9003, 3))) {
        $port = $pair[0]
        $id = $pair[1]
        $args = @("$port", "$id") + $workerArgsBase
        Write-Host "Starting Worker $id on 127.0.0.1:$port ($Mode mode)..."
        $proc = Start-Process -FilePath (Join-Path $PSScriptRoot "worker.exe") `
                              -ArgumentList $args `
                              -WindowStyle Minimized `
                              -PassThru
        $workers += $proc
    }

    Start-Sleep -Seconds 1
    Start-Job -ScriptBlock {
        Start-Sleep -Seconds 2
        Start-Process "http://localhost:8080"
    } | Out-Null

    Write-Host "Launching master.exe (Dashboard: http://localhost:8080)..."
    & (Join-Path $PSScriptRoot "master.exe")
}
finally {
    Write-Host "Cleaning up worker daemons..."
    foreach ($p in $workers) {
        if ($p -and -not $p.HasExited) {
            Stop-Process -Id $p.Id -Force -ErrorAction SilentlyContinue
        }
    }
}
