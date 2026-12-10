@echo off
setlocal
set "KAFKA_MCP_ACTION=kafka_get_topic_partitions"
call "%~dp0listar_topics.bat" %*
exit /b %ERRORLEVEL%
