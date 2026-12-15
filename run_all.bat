@echo off
setlocal
cd /d "%~dp0"

set MODE_FLAG=--quick
if /I "%1"=="full" set MODE_FLAG=

echo ==================================================
echo Online Exam Server - Verification and Experiments
echo Mode flag: %MODE_FLAG%
echo ==================================================

echo.
echo [0/8] Running automated verification suite...
python tests\verify_all.py
if errorlevel 1 exit /b 1

echo.
echo [1/8] Running E1: Concurrency comparison...
python experiments\e1_concurrency.py %MODE_FLAG%
if errorlevel 1 exit /b 1

echo.
echo [2/8] Running E2: Start-of-exam login burst...
python experiments\e2_login_burst.py %MODE_FLAG%
if errorlevel 1 exit /b 1

echo.
echo [3/8] Running E3: Deadline submission spike...
python experiments\e3_deadline_spike.py %MODE_FLAG%
if errorlevel 1 exit /b 1

echo.
echo [4/8] Running E4: TIME_WAIT and connection reuse...
python experiments\e4_time_wait.py %MODE_FLAG%
if errorlevel 1 exit /b 1

echo.
echo [5/8] Running E5: Failure and recovery...
python experiments\e5_failure_recovery.py %MODE_FLAG%
if errorlevel 1 exit /b 1

echo.
echo [6/8] Running E6: Heterogeneous clients...
python experiments\e6_heterogeneous.py %MODE_FLAG%
if errorlevel 1 exit /b 1

echo.
echo [7/8] Running E7: Defensive security and overload (isolated localhost)...
python experiments\e7_security_overload.py %MODE_FLAG%
if errorlevel 1 exit /b 1

echo.
echo [8/8] Running E8: TCP tuning comparison...
python experiments\e8_tcp_tuning.py %MODE_FLAG%
if errorlevel 1 exit /b 1

echo.
echo ==================================================
echo All tests and experiments completed!
echo Check the logs\ directory for CSV and JSON results.
echo ==================================================
endlocal
