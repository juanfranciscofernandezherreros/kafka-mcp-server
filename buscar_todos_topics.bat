@echo off
setlocal
set "KAFKA_MCP_ACTION=kafka_search_all_topics"
call "%~dp0listar_topics.bat" %*
exit /b %ERRORLEVEL%
