@echo off
setlocal
set "KAFKA_MCP_ACTION=kafka_search_by_key"
call "%~dp0listar_topics.bat" %*
exit /b %ERRORLEVEL%
