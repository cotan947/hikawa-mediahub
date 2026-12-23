@echo off
setlocal
set PYTHONUTF8=1
if "%HIKAWA_SERVER_URL%"=="" set HIKAWA_SERVER_URL=http://127.0.0.1:8765
"%~dp0..\.venv_mcp\Scripts\python.exe" "%~dp0..\src\mcp_server.py" %*
