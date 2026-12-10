@echo off
setlocal
set "KAFKA_MCP_ACTION=kafka_get_latest_messages"
call "%~dp0listar_topics.bat" %*
exit /b %ERRORLEVEL%
