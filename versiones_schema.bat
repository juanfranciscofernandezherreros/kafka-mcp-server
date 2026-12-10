@echo off
setlocal
set "KAFKA_MCP_ACTION=kafka_schema_versions"
call "%~dp0listar_topics.bat" %*
exit /b %ERRORLEVEL%
