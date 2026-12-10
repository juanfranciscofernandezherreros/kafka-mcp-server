@echo off
setlocal
set "KAFKA_MCP_ACTION=kafka_get_topic_config"
call "%~dp0listar_topics.bat" %*
exit /b %ERRORLEVEL%
