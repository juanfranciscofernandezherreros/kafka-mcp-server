@echo off
setlocal
set "KAFKA_MCP_ACTION=web_ui"
call "%~dp0listar_topics.bat" %*
exit /b %ERRORLEVEL%
