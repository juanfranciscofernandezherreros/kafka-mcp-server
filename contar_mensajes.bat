@echo off
setlocal
call "%~dp0listar_topics.bat" --count %*
exit /b %ERRORLEVEL%
