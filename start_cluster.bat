@echo off
setlocal
cd /d "%~dp0"

set "WORKER_ARGS="
if /I "%~1"=="--mode" if /I "%~2"=="docker" set "WORKER_ARGS=--mode docker"
if /I "%~1"=="--docker" set "WORKER_ARGS=--mode docker"

if not exist "%~dp0workload_runner.exe" (
    echo [ERROR] workload_runner.exe not found. Run 'make' in MSYS2 UCRT64 first.
    exit /b 1
)
if not exist "%~dp0worker.exe" (
    echo [ERROR] worker.exe not found. Run 'make' in MSYS2 UCRT64 first.
    exit /b 1
)
if not exist "%~dp0master.exe" (
    echo [ERROR] master.exe not found. Run 'make' in MSYS2 UCRT64 first.
    exit /b 1
)

echo Launching Worker 1 (:9001)...
start "Worker-1 (:9001)" /MIN "%~dp0worker.exe" 9001 1 %WORKER_ARGS%
echo Launching Worker 2 (:9002)...
start "Worker-2 (:9002)" /MIN "%~dp0worker.exe" 9002 2 %WORKER_ARGS%
echo Launching Worker 3 (:9003)...
start "Worker-3 (:9003)" /MIN "%~dp0worker.exe" 9003 3 %WORKER_ARGS%

timeout /t 1 /nobreak >nul
start "" cmd /c "timeout /t 2 /nobreak >nul && start http://localhost:8080"

echo Launching Master Control Plane + Web Dashboard (http://localhost:8080)...
"%~dp0master.exe"

echo Stopping worker daemons...
taskkill /IM worker.exe /F >nul 2>&1
endlocal
