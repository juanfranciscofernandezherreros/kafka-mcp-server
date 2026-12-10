@echo off
setlocal
set "KAFKA_MCP_ACTION=kafka_diagnose_endpoints"
call "%~dp0listar_topics.bat" %*
exit /b %ERRORLEVEL%
