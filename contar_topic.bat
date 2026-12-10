@echo off
setlocal
set "KAFKA_MCP_ACTION=kafka_count_messages"
call "%~dp0listar_topics.bat" %*
exit /b %ERRORLEVEL%
