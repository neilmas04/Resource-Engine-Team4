@echo off
setlocal
cd /d "%~dp0"

set "CONFIG_FILE=%~1"
if "%CONFIG_FILE%"=="" set "CONFIG_FILE=nodes.conf"
set "SCHED_MODE=%~2"
if "%SCHED_MODE%"=="" set "SCHED_MODE=bfd"

if not exist "%~dp0master.exe" (
    echo [ERROR] master.exe not found. Run 'make' in MSYS2 UCRT64 first.
    exit /b 1
)
if not exist "%CONFIG_FILE%" (
    echo [ERROR] Config file '%CONFIG_FILE%' not found.
    echo Copy nodes.conf.example to nodes.conf and fill in your VM IPs.
    exit /b 1
)

start "" cmd /c "timeout /t 2 /nobreak >nul && start http://localhost:8080"
echo Launching Master Control Plane (Multi-VM, config=%CONFIG_FILE%, scheduler=%SCHED_MODE%)...
"%~dp0master.exe" --config "%CONFIG_FILE%" --scheduler %SCHED_MODE%
endlocal
