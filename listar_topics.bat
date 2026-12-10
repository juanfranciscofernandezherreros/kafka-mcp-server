@echo off
setlocal EnableExtensions DisableDelayedExpansion
pushd "%~dp0" || exit /b 1

set "SSL_OVERRIDE="
if "%~1"=="" goto args_ok
if /I "%~1"=="--ignore-ssl" goto ignore_ssl
if /I "%~1"=="--verify-ssl" goto verify_ssl
goto usage

:ignore_ssl
if not "%~2"=="" goto usage
set "KAFKA_REST_IGNORE_SSL=true"
set "SSL_OVERRIDE=true"
echo WARNING: REST Proxy certificate verification disabled for this run.
goto args_ok

:verify_ssl
if not "%~2"=="" goto usage
set "KAFKA_REST_IGNORE_SSL=false"
set "SSL_OVERRIDE=false"

:args_ok
set "STEP=Checking Docker Desktop"
docker info >nul 2>&1
if errorlevel 1 goto failed
docker compose version >nul 2>&1
if not errorlevel 1 (
    set "COMPOSE=docker compose"
    goto compose_ok
)
docker-compose version >nul 2>&1
if errorlevel 1 goto failed
set "COMPOSE=docker-compose"

:compose_ok
set "REST=%COMPOSE% -p kafka-rest -f docker-compose.rest.yml"
set "STEP=Checking REST configuration"
%REST% config --quiet
if errorlevel 1 goto failed

set "STEP=Stopping previous local MCP to free port 8888"
echo [1/5] Stopping previous local MCP, if running...
%COMPOSE% -f docker-compose.yml stop kafka-mcp
if errorlevel 1 goto failed

set "STEP=Starting REST MCP"
echo [2/5] Starting REST MCP with cached image, without build or pull...
%REST% up -d --force-recreate --no-build --pull never
if errorlevel 1 goto failed

set "STEP=Waiting for MCP"
echo [3/5] Checking MCP startup...
set /a ATTEMPT=0 >nul
:wait_mcp
%REST% exec -T kafka-mcp python /app/list_rest_topics.py --tools-only >nul 2>&1
if not errorlevel 1 goto mcp_ready
set /a ATTEMPT+=1 >nul
if %ATTEMPT% GEQ 20 goto startup_failed
ping -n 3 127.0.0.1 >nul
goto wait_mcp

:startup_failed
%REST% exec -T kafka-mcp python /app/list_rest_topics.py --tools-only
goto failed

:mcp_ready
echo PASS: MCP is running; kafka_list_topics is available
set "STEP=Checking effective SSL configuration"
echo [4/5] Checking SSL configuration inside container...
%REST% exec -T kafka-mcp python -c "import os,sys; v=os.getenv('KAFKA_REST_IGNORE_SSL','false').strip().lower(); print('KAFKA_REST_IGNORE_SSL='+v); sys.exit(0 if v in ('true','false') else 1)"
if errorlevel 1 goto failed
if not defined SSL_OVERRIDE goto list_topics
%REST% exec -T kafka-mcp python -c "import os,sys; sys.exit(0 if os.getenv('KAFKA_REST_IGNORE_SSL','').strip().lower() == '%SSL_OVERRIDE%' else 1)"
if errorlevel 1 goto failed

:list_topics
set "STEP=Listing corporate Kafka topics through MCP"
echo [5/5] Listing all visible topics...
%REST% exec -T kafka-mcp python /app/list_rest_topics.py
if errorlevel 1 goto list_failed
echo.
echo SUCCESS: Topic listing completed. REST MCP remains running.
popd
exit /b 0

:list_failed
echo.
echo [DIAGNOSTIC] Listing failed. Checking effective Python TLS and proxy settings...
%REST% exec -T kafka-mcp python -c "import os,ssl,urllib.request; print('Python TLS:',ssl.OPENSSL_VERSION); print('SSL ignore:',os.getenv('KAFKA_REST_IGNORE_SSL','false')); print('Proxy mode:',os.getenv('KAFKA_REST_PROXY_MODE','environment')); print('HTTPS proxy configured:',bool(urllib.request.getproxies().get('https')))"
echo [DIAGNOSTIC] Comparing with devtools-kafka JDK HTTP client on Windows...
set "JAVA_EXE=java.exe"
if defined JAVA_HOME if exist "%JAVA_HOME%\bin\java.exe" set "JAVA_EXE=%JAVA_HOME%\bin\java.exe"
"%JAVA_EXE%" -version >nul 2>&1
if errorlevel 1 goto java_missing
%REST% exec -T kafka-mcp python -c "import os; print(os.environ['KAFKA_REST_TOPICS_URL']); print(os.getenv('KAFKA_REST_IGNORE_SSL','false').strip().lower())" | "%JAVA_EXE%" "%~dp0scripts\DevtoolsKafkaProbe.java"
if errorlevel 1 goto failed
echo [DIAGNOSTIC] Java reached HTTP 200 on Windows but MCP failed in Docker.
echo [DIAGNOSTIC] Compare Docker network, proxy and TLS configuration with Windows.
goto failed

:java_missing
echo [DIAGNOSTIC] Java unavailable; optional comparison skipped. No installation required.
goto failed

:usage
echo Usage: listar_topics.bat [--ignore-ssl ^| --verify-ssl]
echo Use --ignore-ssl only if your organization authorizes the TLS exception.
popd
exit /b 2

:failed
echo.
echo ERROR: %STEP%
echo See TEST_LIST_TOPICS.md for SSL, image and connection diagnostics.
if defined REST %REST% logs --tail=50 kafka-mcp
popd
exit /b 1
