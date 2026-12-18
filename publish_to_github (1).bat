@echo off
chcp 65001 >nul
cd /d "%~dp0"
title Publish project to GitHub

where git >nul 2>nul
if errorlevel 1 goto nogit

if not exist .gitignore (
  echo *.exe> .gitignore
  echo publish_to_github.bat>> .gitignore
)
if exist .git rmdir /s /q .git
git init -b main

set HAVE=
for /f "delims=" %%i in ('git config user.email') do set HAVE=1
if defined HAVE goto ident_ok
echo First time only: git needs your name and email.
set /p EM=Your email: 
set /p NM=Your name: 
git config user.email "%EM%"
git config user.name "%NM%"
:ident_ok

git rev-parse --verify HEAD >nul 2>nul
if not errorlevel 1 goto rest
call :c "Set up project: go.mod, README and launch scripts" go.mod README.md run_gui.bat run_gui.sh .gitignore
call :c "Add RESP2 protocol layer: encoder, incremental parser, formatter" resp
call :c "Add error kinds and command line parser" redisclient/errors.go redisclient/parse.go
call :c "Add TCP client: timeouts, AUTH and automatic reconnect with backoff" redisclient/client.go
call :c "Add pipelining" redisclient/pipeline.go
call :c "Add pipelining benchmark" redisclient/bench.go
call :c "Add demo server" demoserver cmd/demoserver
call :c "Add command-line interface" cmd/redisclient/main.go
call :c "Add browser GUI with command buttons and pipeline examples" gui cmd/gui
call :c "Add automated tests" tests cmd/redisclient/main_test.go
call :c "Add project report and screenshots" docs
:rest

git add -A
git diff --cached --quiet
if errorlevel 1 git commit -m "Update project"
git branch -M main

where gh >nul 2>nul
if errorlevel 1 goto manual
gh auth status >nul 2>nul
if errorlevel 1 goto manual
echo Creating a public repository on your GitHub...
gh repo create redis-text-client --public --source=. --remote=origin --push
if not errorlevel 1 goto done
echo Automatic creation failed, using the manual way.

:manual
git remote get-url origin >nul 2>nul
if not errorlevel 1 goto push
echo.
echo 1. Open https://github.com/new
echo 2. Name it redis-text-client, choose Public, do NOT add a README, click Create
echo 3. Copy the repository URL and paste it here
echo.
set /p URL=Repository URL: 
git remote add origin %URL%

:push
echo.
echo This will REPLACE everything on GitHub in:
git remote get-url origin
echo Press any key to continue, or close this window to cancel.
pause >nul
git push -u origin main --force
if errorlevel 1 goto failed

:done
echo.
echo Done. Your project is published:
git remote get-url origin
echo.
git log --oneline
pause
exit /b 0

:nogit
echo Git is not installed. Install it from https://git-scm.com/download/win and run this file again.
pause
exit /b 1

:failed
echo.
echo Push failed. Check the URL and that you are signed in to GitHub, then run this file again.
pause
exit /b 1

:c
set MSG=%~1
shift
set FILES=
:cl
if "%~1"=="" goto cdo
set FILES=%FILES% "%~1"
shift
goto cl
:cdo
git add -- %FILES%
git commit -m "%MSG%"
exit /b
