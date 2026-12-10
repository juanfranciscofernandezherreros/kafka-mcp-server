@echo off
setlocal
set "KAFKA_MCP_ACTION=menu"
call "%~dp0listar_topics.bat" %*
exit /b %ERRORLEVEL%
