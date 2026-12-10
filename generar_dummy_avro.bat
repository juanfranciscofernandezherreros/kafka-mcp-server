@echo off
setlocal
set "KAFKA_MCP_ACTION=kafka_generate_dummy"
call "%~dp0listar_topics.bat" %*
exit /b %ERRORLEVEL%
