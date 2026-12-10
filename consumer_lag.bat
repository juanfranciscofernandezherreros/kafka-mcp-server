@echo off
setlocal
set "KAFKA_MCP_ACTION=kafka_get_consumer_lag"
call "%~dp0listar_topics.bat" %*
exit /b %ERRORLEVEL%
