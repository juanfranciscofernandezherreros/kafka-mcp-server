@echo off
setlocal
set "KAFKA_MCP_ACTION=kafka_validate_avro"
call "%~dp0listar_topics.bat" %*
exit /b %ERRORLEVEL%
