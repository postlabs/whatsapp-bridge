@echo off
setlocal
cd /d %~dp0
if not exist bin mkdir bin

REM cgo c-shared DLL — requires mingw-w64 gcc on PATH. winget install
REM BrechtSanders.WinLibs.POSIX.UCRT.LLVM puts it under
REM %LOCALAPPDATA%\Microsoft\WinGet\Packages\BrechtSanders.WinLibs.*\mingw64\bin
set MINGW=%LOCALAPPDATA%\Microsoft\WinGet\Packages\BrechtSanders.WinLibs.POSIX.UCRT.LLVM_Microsoft.Winget.Source_8wekyb3d8bbwe\mingw64\bin
if exist "%MINGW%\gcc.exe" set PATH=%MINGW%;%PATH%

set CGO_ENABLED=1
go build -buildvcs=false -buildmode=c-shared -ldflags "-s -w" -o bin\pixie_wa.dll .
endlocal
