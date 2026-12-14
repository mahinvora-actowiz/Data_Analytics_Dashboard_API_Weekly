@echo off
setlocal

REM ============================================================
REM run_flipkart_import.bat
REM Imports flipkart_offers_extracted_YYYYMMDD.xlsx into MongoDB
REM as collection "flipkart_offers_YYYYMMDD".
REM
REM Place this .bat, import_flipkart_offers.py, and the Excel
REM file in the SAME folder, then double-click this file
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
    python import_flipkart_offers.py
) else (
    echo Importing file: %~1
    python import_flipkart_offers.py "%~1"
)

echo.
if errorlevel 1 (
    echo Import FAILED. See the error above.
) else (
    echo Import completed successfully.
)

pause
