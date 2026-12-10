@echo off
setlocal
set "KAFKA_MCP_ACTION=kafka_search_by_field"
call "%~dp0listar_topics.bat" %*
exit /b %ERRORLEVEL%
