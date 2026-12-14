@echo off
setlocal enabledelayedexpansion

:: ==========================================
:: CONFIGURATION - INSTANCE 1
:: ==========================================
set "PROJECT_DIR_1=F:\Data_Analytics_Dashboard_API_Weekly\Data_Analytics_Dashboard_API_Weekly"
set "API_PORT_1=9004"

:: ==========================================
:: CONFIGURATION - INSTANCE 2
:: ==========================================
set "PROJECT_DIR_2=F:\Mahin\Data_Analytics_Dashboard_API_Weekly"
set "API_PORT_2=9003"

:: ==========================================
:: SHARED CONFIGURATION
:: ==========================================
set "PYTHON_EXE=C:\Python314\python.exe"
set "SCRIPT1=PROCESS_RAW_DATA\copy_and_insert.py"
set "SCRIPT2=PROCESS_RAW_DATA\etl_import.py"
set "API_SCRIPT=main_Live.py"
set "ETL_ERROR=0"
set "MONITOR_DIR=F:\Data_Analytics_Dashboard_API_Weekly\Data_Analytics_Dashboard_API_Weekly\PROCESS_RAW_DATA" 
set "MONITOR_SCRIPT=monitor_flipkart_parquet.py"
set "PIPELINE_RC=0"

:: ==========================================
:: [1/4] RUNNING COPY AND INSERT (MongoDB)
:: ==========================================
cd /d "%PROJECT_DIR_1%"
"%PYTHON_EXE%" "%SCRIPT1%"
if %errorlevel% neq 0 (
    echo.
    echo COPY AND INSERT FAILED! Aborting pipeline.
    set "PIPELINE_RC=1"
    goto :end
)

echo.
echo ==========================================
echo [2/4] STOPPING BOTH APIS
echo ==========================================
call :StopApiOnPort "%API_PORT_1%"
call :StopApiOnPort "%API_PORT_2%"

echo Waiting 3 seconds for Windows to release file locks...
timeout /t 3 /nobreak >nul

:: ==========================================
:: [3/4] RUNNING ETL IMPORT (DuckDB)
:: ==========================================
cd /d "%PROJECT_DIR_1%"
"%PYTHON_EXE%" "%SCRIPT2%"
set "ETL_ERROR=%errorlevel%"

echo.
echo ==========================================
echo [4/4] RESTARTING BOTH APIS
echo ==========================================
:: IMPORTANT: %API_SCRIPT% must always appear as its own argument here (not merged
:: into another string) — this is what lets the stop step find each one by filename.
echo Starting instance 1 (port %API_PORT_1%) from "%PROJECT_DIR_1%"...
start "Flipkart Analytics API - %API_PORT_1%" /D "%PROJECT_DIR_1%" "%PYTHON_EXE%" "%API_SCRIPT%"

@REM  echo Starting instance 2 (port %API_PORT_2%) from "%PROJECT_DIR_2%"...
@REM  start "Flipkart Analytics API - %API_PORT_2%" /D "%PROJECT_DIR_2%" "%PYTHON_EXE%" "%API_SCRIPT%"

if "!ETL_ERROR!" neq "0" (
    echo.
    echo WARNING: ETL IMPORT FAILED, but both APIs have been restarted.
    set "PIPELINE_RC=2"
    goto :end
)

echo.
echo ==========================================
echo FULL PIPELINE COMPLETED SUCCESSFULLY!
echo ==========================================

echo.
echo ==========================================
echo [5/5] RUNNING FLIPKART MONITOR
echo ==========================================
cd /d "%MONITOR_DIR%"
"%PYTHON_EXE%" "%MONITOR_SCRIPT%"

if %errorlevel% neq 0 (
    echo.
    echo WARNING: Flipkart Monitor script finished with errors.
    set "PIPELINE_RC=3"
) else (
    echo.
    echo Flipkart Monitor completed successfully.
)

goto :end

:: ==========================================
:: SUBROUTINE: StopApiOnPort
:: Kills only the process actually LISTENING on the given port.
:: ==========================================
:StopApiOnPort
set "TARGET_PORT=%~1"
echo.
echo Searching for the process bound to port %TARGET_PORT%...
powershell -NoProfile -ExecutionPolicy Bypass -File "%~dp0stop_api.ps1" -Port %TARGET_PORT% -ScriptName "%API_SCRIPT%"
if errorlevel 1 (
    echo WARNING: Port %TARGET_PORT% cleanup reported a problem. Restart below may fail to bind.
)
exit /b 0

:: ==========================================
:: END OF SCRIPT
:: ==========================================
:end
echo.
echo ==========================================
echo Script finished. Exit code %PIPELINE_RC%
echo ==========================================
if defined JOB_ID "%PYTHON_EXE%" "%MONITOR_DIR%\job_logger.py" finish %PIPELINE_RC%
if not defined NO_PAUSE (
    echo Press any key to close this window...
    pause >nul
)
endlocal & exit /b %PIPELINE_RC%