@echo off
setlocal

REM ============================================================
REM run_flipkart_monitor.bat
REM Monitors flipkart data and sends alerts
REM
REM Place this .bat and monitor_flipkart_parquet.py in the SAME folder, then double-click this file
REM (or schedule it in Windows Task Scheduler to run daily).
REM ============================================================

cd /d "%~dp0"

echo Checking Python installation...
where python >nul 2>nul
if errorlevel 1 (
    echo ERROR: Python was not found on PATH. Install Python 3 from python.org and re-run.
    pause
    exit /b 1
)

echo.
if "%~1"=="" (
    echo No file specified - script will auto-pick the newest
    echo flipkart_offers_extracted_*.xlsx file in this folder.
    python monitor_flipkart_parquet.py
) else (
    echo Importing file: %~1
    python monitor_flipkart_parquet.py "%~1"
)

echo.
if errorlevel 1 (
    echo Import FAILED. See the error above.
) else (
    echo Import completed successfully.
)

pause
