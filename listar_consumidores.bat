@echo off
setlocal
set "KAFKA_MCP_ACTION=kafka_list_consumer_groups"
call "%~dp0listar_topics.bat" %*
exit /b %ERRORLEVEL%
