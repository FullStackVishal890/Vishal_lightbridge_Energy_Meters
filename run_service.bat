@echo off
setlocal
cd /d "%~dp0"
:restart_loop
python main.py
echo [%date% %time%] lightbridge_Energy_Meters exited with code %ERRORLEVEL%. Restarting in 10s... >> logs\service_watchdog.log
timeout /t 10 /nobreak >nul
goto restart_loop
