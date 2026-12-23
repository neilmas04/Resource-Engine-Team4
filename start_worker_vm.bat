@echo off
setlocal
cd /d "%~dp0"

set "PORT=%~1"
if "%PORT%"=="" set "PORT=9001"
set "WORKER_ID=%~2"
if "%WORKER_ID%"=="" set "WORKER_ID=1"
set "MODE_ARGS="
if /I "%~3"=="docker" set "MODE_ARGS=--mode docker"
if /I "%~3"=="--docker" set "MODE_ARGS=--mode docker"
if /I "%~3"=="--mode" if /I "%~4"=="docker" set "MODE_ARGS=--mode docker"

if not exist "%~dp0workload_runner.exe" (
    echo [ERROR] workload_runner.exe not found. Run 'make' in MSYS2 UCRT64 first.
    exit /b 1
)
if not exist "%~dp0worker.exe" (
    echo [ERROR] worker.exe not found. Run 'make' in MSYS2 UCRT64 first.
    exit /b 1
)

echo Launching remote VM worker #%WORKER_ID% on 0.0.0.0:%PORT% %MODE_ARGS%...
"%~dp0worker.exe" %PORT% %WORKER_ID% --bind 0.0.0.0 %MODE_ARGS%
endlocal
