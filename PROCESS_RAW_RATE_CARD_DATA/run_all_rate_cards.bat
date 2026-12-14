@echo off
:: ===========================================================================
:: run_all_rate_cards.bat
:: Optional single entry point that runs BOTH pipelines back-to-back:
::   1. run_reverse_shipping_fee.bat
::   2. run_fixed_fee.bat
::
:: Use this INSTEAD OF scheduling the two .bat files as separate Task
:: Scheduler tasks, if you'd rather have one daily task that does both.
:: Each still writes its own log under logs\.
::
:: Fixed Fee still runs even if Reverse Shipping Fee fails, so one bad
:: sheet doesn't block the other - check the logs afterwards either way.
:: ===========================================================================

set "SCRIPT_DIR=F:\Mahin\Data_Analytics_Dashboard_API_Weekly\PROCESS_RAW_RATE_CARD_DATA"
cd /d "%SCRIPT_DIR%"

echo Running Reverse Shipping Fee pipeline...
call run_reverse_shipping_fee.bat
set "RSF_EXIT=%ERRORLEVEL%"

echo Running Fixed Fee pipeline...
call run_fixed_fee.bat
set "FF_EXIT=%ERRORLEVEL%"

if not "%RSF_EXIT%"=="0" (
    echo [WARNING] Reverse Shipping Fee pipeline failed - check logs\
)
if not "%FF_EXIT%"=="0" (
    echo [WARNING] Fixed Fee pipeline failed - check logs\
)

if not "%RSF_EXIT%"=="0" exit /b 1
if not "%FF_EXIT%"=="0" exit /b 1
exit /b 0