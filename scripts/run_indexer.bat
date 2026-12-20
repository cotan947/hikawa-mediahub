@echo off
if "%~1"=="" (
    echo Usage: run_indexer.bat "W:\YourMediaFolder"
    pause
    exit /b 1
)
cd /d "%~dp0..\src"
python media_tag_engine.py --root "%~1"
pause
