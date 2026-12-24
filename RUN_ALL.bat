@echo off
setlocal enabledelayedexpansion
title PolicyPulse AI - One-Click Control Tower Launcher
cd /d "%~dp0"

echo ============================================================
echo   PolicyPulse AI: Payment Integrity Policy Benchmarking
echo ============================================================
echo.

where py >nul 2>&1
if %errorlevel%==0 (
    set "PY_CMD=py -3"
) else (
    where python >nul 2>&1
    if %errorlevel%==0 (
        set "PY_CMD=python"
    ) else (
        echo [ERROR] Python 3.10+ not found. Install from https://www.python.org/downloads/
        pause
        exit /b 1
    )
)

if not exist ".venv\Scripts\python.exe" (
    echo [1/5] Creating virtual environment ^(.venv^)...
    %PY_CMD% -m venv .venv
    if errorlevel 1 ( pause & exit /b 1 )
) else (
    echo [1/5] Using existing virtual environment ^(.venv^)...
)

set "VENV_PY=.venv\Scripts\python.exe"

echo [2/5] Installing pure-Python dependencies ^(zero C++ compiler required^)...
"%VENV_PY%" -m pip install --upgrade pip >nul 2>&1
"%VENV_PY%" -m pip install --prefer-binary -e ".[dev]"
if errorlevel 1 (
    echo [ERROR] Dependency installation failed.
    pause
    exit /b 1
)

echo.
echo [3/5] Running full end-to-end pipeline ^(ingest -^> extract -^> compare -^> eval -^> dashboard^)...
"%VENV_PY%" -m pipeline run-all
if errorlevel 1 ( pause & exit /b 1 )

echo.
echo [4/5] Running automated verification suite ^(pytest^)...
"%VENV_PY%" -m pytest -v

echo.
echo ============================================================
echo   ALL SYSTEMS READY!
echo   Outputs generated:
echo     - reports\benchmarking_dashboard.html
echo     - reports\audit_leads.csv
echo     - reports\eval_summary.json
echo     - data\db\policies.sqlite
echo ============================================================
echo.
echo [5/5] Launching PolicyPulse AI Live Control Tower at http://127.0.0.1:8080 ...
echo       ^(Click "Sync Official Websites Now" inside the UI to pull live CMS/UHC/Aetna/Cigna/Anthem docs!^)
echo       Press Ctrl+C to stop the server.
"%VENV_PY%" -m pipeline serve --host 127.0.0.1 --port 8080
pause
