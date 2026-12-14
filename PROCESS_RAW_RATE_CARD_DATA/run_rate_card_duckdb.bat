@echo off
setlocal

REM ============================================================
REM run_rate_card_duckdb.bat
REM Processes rate card data using DuckDB
REM
REM Place this .bat and the data file in the SAME folder, then double-click this file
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
    echo rate_card_data_*.xlsx file in this folder.
    python insert_rate_card_into_duckdb.py
) else (
    echo Processing file: %~1
    python insert_rate_card_into_duckdb.py "%~1"
)

echo.
if errorlevel 1 (
    echo Processing FAILED. See the error above.
) else (
    echo Processing completed successfully.
)

pause
