@echo off
cd /d "%~dp0"
powershell -NoProfile -ExecutionPolicy Bypass -File "%~dp0run-bench.ps1" %*
echo.
echo Done. Send the file results\results.txt
pause
