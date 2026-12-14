@echo off
setlocal EnableDelayedExpansion

:: ===========================================================================
:: run_reverse_shipping_fee.bat
:: Daily Task Scheduler entry point for the Flipkart Reverse Shipping Fee
:: rate-card comparison + MongoDB import pipeline.
::
:: What it does, in order:
::   1. Runs compare_reverse_shipping_fee.py
::   2. Reads that script's own TODAY=/YESTERDAY=/OUTPUT_FILE= lines back
::      out of its output, so this .bat never has to compute or guess
::      dates itself.
::   3. Runs insert_reverse_shipping_fee.py with those exact values ->
::      loads the xlsx into MongoDB collection
::      reverse_shipping_fee_<todayYYYYMMDD>_<yesterdayYYYYMMDD>
::   4. Logs everything to logs\reverse_shipping_fee_<timestamp>.log
::
:: If step 1 fails, step 3 is skipped (nothing bad gets imported).
:: ===========================================================================

:: --- EDIT THESE FOR YOUR MACHINE ------------------------------------------
set "SCRIPT_DIR=F:\Mahin\Data_Analytics_Dashboard_API_Weekly\PROCESS_RAW_RATE_CARD_DATA"
set "PYTHON_EXE=python"
:: ---------------------------------------------------------------------------

cd /d "%SCRIPT_DIR%"
if errorlevel 1 (
    echo [ERROR] Could not cd to %SCRIPT_DIR%
    exit /b 1
)

if not exist logs mkdir logs

:: Explicit, locale-independent timestamp (avoids %date%/%time% formatting
:: differing between US/Canada/India regional settings on the server).
for /f %%T in ('powershell -NoProfile -Command "Get-Date -Format yyyyMMdd_HHmmss"') do set "TIMESTAMP=%%T"
set "LOGFILE=logs\reverse_shipping_fee_%TIMESTAMP%.log"

echo ============================================== >> "%LOGFILE%"
echo Run started (local time): %date% %time% >> "%LOGFILE%"
echo ============================================== >> "%LOGFILE%"

:: --- Step 1: run the comparison script (it resolves its own dates) --------
echo --- Running compare_reverse_shipping_fee.py --- >> "%LOGFILE%"

set "COMPARE_OUT=%TEMP%\rsf_compare_%TIMESTAMP%.txt"
%PYTHON_EXE% compare_reverse_shipping_fee.py > "%COMPARE_OUT%" 2>&1
set "COMPARE_EXIT=%ERRORLEVEL%"

type "%COMPARE_OUT%" >> "%LOGFILE%"
type "%COMPARE_OUT%"

if not "%COMPARE_EXIT%"=="0" (
    echo [ERROR] compare_reverse_shipping_fee.py failed with exit code %COMPARE_EXIT% >> "%LOGFILE%"
    echo [ERROR] compare_reverse_shipping_fee.py failed - see %LOGFILE%
    del "%COMPARE_OUT%" >nul 2>&1
    exit /b 1
)

:: --- Step 2: pull TODAY / YESTERDAY / OUTPUT_FILE out of its own output ---
set "TODAY="
set "YESTERDAY="
set "OUTPUT_FILE="
for /f "tokens=1,2 delims==" %%A in ('findstr /b "TODAY= YESTERDAY= OUTPUT_FILE=" "%COMPARE_OUT%"') do (
    if "%%A"=="TODAY" set "TODAY=%%B"
    if "%%A"=="YESTERDAY" set "YESTERDAY=%%B"
    if "%%A"=="OUTPUT_FILE" set "OUTPUT_FILE=%%B"
)
del "%COMPARE_OUT%" >nul 2>&1

if "%TODAY%"=="" (
    echo [ERROR] Could not find TODAY= in compare script output >> "%LOGFILE%"
    exit /b 1
)
if "%OUTPUT_FILE%"=="" (
    echo [ERROR] Could not find OUTPUT_FILE= in compare script output >> "%LOGFILE%"
    exit /b 1
)

echo Today=%TODAY%  Yesterday=%YESTERDAY%  Output=%OUTPUT_FILE% >> "%LOGFILE%"
echo Today=%TODAY%  Yesterday=%YESTERDAY%

:: --- Step 3: insert into MongoDB -------------------------------------------
echo. >> "%LOGFILE%"
echo --- Running insert_reverse_shipping_fee.py --- >> "%LOGFILE%"

%PYTHON_EXE% insert_reverse_shipping_fee.py --input "%OUTPUT_FILE%" --today-date %TODAY% --yesterday-date %YESTERDAY% --drop-existing >> "%LOGFILE%" 2>&1
set "INSERT_EXIT=%ERRORLEVEL%"

if not "%INSERT_EXIT%"=="0" (
    echo [ERROR] insert_reverse_shipping_fee.py failed with exit code %INSERT_EXIT% >> "%LOGFILE%"
    echo [ERROR] insert_reverse_shipping_fee.py failed - see %LOGFILE%
    exit /b 1
)

echo. >> "%LOGFILE%"
echo Run completed OK: %date% %time% >> "%LOGFILE%"
echo Done.
exit /b 0