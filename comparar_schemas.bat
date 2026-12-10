@echo off
setlocal
set "KAFKA_MCP_ACTION=kafka_compare_schemas"
call "%~dp0listar_topics.bat" %*
exit /b %ERRORLEVEL%
