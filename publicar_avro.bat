@echo off
setlocal
set "KAFKA_MCP_ACTION=kafka_send_avro_message"
call "%~dp0listar_topics.bat" %*
exit /b %ERRORLEVEL%
