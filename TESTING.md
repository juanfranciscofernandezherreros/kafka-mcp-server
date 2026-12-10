# Prueba completa de Kafka MCP Server

Guía de validación local en Windows (PowerShell y CMD). El objetivo es comprobar Docker, la conexión Kafka, el protocolo MCP y la búsqueda real de eventos. Los resultados indicados son esperados, no resultados de una ejecución ya realizada.

## 1. Requisitos

- Docker Desktop arrancado, usando contenedores Linux, y Docker Compose.
- Git.
- Puertos locales 9092 (Kafka) y 8888 (MCP) disponibles.
- Acceso a los registros de imágenes y paquetes Python. No se requieren certificados para la comunicación local Kafka/MCP.
- Node.js/npm solamente para MCP Inspector (prueba manual opcional).

En los ejemplos se utiliza `docker-compose`. Si tienes Compose v2, puedes sustituirlo por `docker compose`.

## 2. Descargar o actualizar y arrancar

Desde PowerShell, si todavía no has clonado el repositorio:

```powershell
git clone https://github.com/juanfranciscofernandezherreros/kafka-mcp-server.git
cd kafka-mcp-server
```

Si ya lo tienes:

```powershell
git pull
```

Comprueba Docker y arranca los servicios:

```powershell
docker version
docker-compose version
docker-compose config
docker-compose up -d --build
```

Si falla pip con CERTIFICATE_VERIFY_FAILED, consulta primero [Build troubleshooting](README.md#build-troubleshooting). Es preferible usar un repositorio de paquetes aprobado o una configuración de confianza válida. Solo si la política de seguridad de tu organización lo permite, puedes aplicar la excepción de verificación SSL para PyPI.

PowerShell:

```powershell
$env:PIP_TRUSTED_HOST="pypi.org files.pythonhosted.org"
docker-compose build --no-cache kafka-mcp
docker-compose up -d
```

CMD:

```cmd
set "PIP_TRUSTED_HOST=pypi.org files.pythonhosted.org"
docker-compose build --no-cache kafka-mcp
docker-compose up -d
```

También puedes configurar esa variable en un archivo local `.env` como se explica en el README. No desactives la verificación por defecto. Esta excepción reduce la seguridad de las descargas y no soluciona errores SSL al descargar imágenes de Docker.

## 3. Comprobar los contenedores y puertos

```powershell
docker-compose ps
docker-compose logs --tail=100 kafka
docker-compose logs --tail=100 kafka-mcp
Test-NetConnection localhost -Port 9092
Test-NetConnection localhost -Port 8888
```

Resultado esperado: `kafka` y `kafka-mcp` en ejecución y healthy; ambas pruebas TCP con `TcpTestSucceeded: True`. Los logs del MCP deberían indicar que Uvicorn escucha en `http://0.0.0.0:8888` dentro del contenedor.

Verifica además la API Kafka desde su propio contenedor (también sirve en CMD):

```powershell
docker-compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --list
```

Debe finalizar correctamente; la lista puede estar vacía. Una conexión TCP exitosa no sustituye la prueba del protocolo MCP.

## 4. Prueba de integración automática

Con ambos servicios healthy, ejecuta el script existente sin instalar Python en Windows.

PowerShell:

```powershell
Get-Content -Raw .\scripts\smoke_test.py | docker-compose exec -T kafka-mcp python -
$LASTEXITCODE
```

CMD:

```cmd
docker-compose exec -T kafka-mcp python - < scripts\smoke_test.py
echo %ERRORLEVEL%
```

El script:

1. Abre una sesión MCP Streamable HTTP en el puerto 8888.
2. Inicializa la sesión y descubre herramientas.
3. Comprueba que existe kafka_search_messages.
4. Crea un topic temporal de nombre único mcp-smoke-...
5. Publica dos mensajes JSON con claves 12345 y 67890.
6. Busca el mensaje 12345 por clave, campo JSON, texto y partición/offset.
7. Comprueba que cada búsqueda devuelve exactamente una coincidencia con el offset esperado.
8. Elimina el topic temporal en el bloque finally.

Resultado esperado:

```text
PASS: MCP tool discovery, Kafka produce, key/JSON/text/offset search
```

Código de salida esperado: 0. El mensaje PASS se imprime antes de la limpieza, por lo que también debes comprobar el código de salida. Si se interrumpe el proceso o falla la limpieza, puede quedar un topic temporal.

Esta prueba no cubre todas las herramientas, la búsqueda por cabeceras, las condiciones de carga, ni todos los casos límite.

## 5. Prueba manual con MCP Inspector

En Windows, abre otra consola:

```powershell
npx.cmd @modelcontextprotocol/inspector
```

En Windows, PowerShell puede bloquear npx.ps1 con un error de directiva de ejecución (PSSecurityException). Usar npx.cmd selecciona el lanzador CMD sin cambiar la política de ejecución de PowerShell ni necesitar permisos de administrador. Si la organización bloquea expresamente la instalación o ejecución de Node/npm, consulta con IT. Si estás en CMD, también puedes utilizar npx @modelcontextprotocol/inspector.

Si npm falla por certificados, usa el registro y la configuración de confianza aprobados por tu organización; la variable PIP_TRUSTED_HOST solo afecta a pip.

En la interfaz de Inspector:

- Transport Type: Streamable HTTP
- URL: http://localhost:8888/mcp
- Pulsa Connect y luego Tools > List Tools.

Deberían aparecer kafka_initialize_connection, kafka_list_topics, kafka_create_topic, kafka_delete_topic, kafka_get_topic_info, kafka_send_message y kafka_search_messages.

No hace falta llamar a kafka_initialize_connection porque el contenedor carga automáticamente kafka.docker.properties. La URL /mcp no es una página web ni una API REST ordinaria.

### 5.1. Crear un topic de prueba

Selecciona `kafka_create_topic` y ejecuta:

```json
{"name":"mcp-manual-test-001","partitions":3,"replication_factor":1}
```

Usa un nombre nuevo si ese topic ya existe; sustituye el nombre en todos los ejemplos siguientes. No utilices un topic real para esta prueba.

Resultado esperado: status success. Comprueba que aparece en `kafka_list_topics` (sin parámetros) y que `kafka_get_topic_info` con `{"name":"mcp-manual-test-001"}` devuelve tres particiones.

### 5.2. Publicar dos mensajes

Herramienta `kafka_send_message`, primera llamada:

```json
{"topic":"mcp-manual-test-001","key":"12345","message":{"orderId":"12345","status":"CREATED","order":{"id":"12345"}}}
```

Segunda llamada:

```json
{"topic":"mcp-manual-test-001","key":"67890","message":{"orderId":"67890","status":"FAILED","order":{"id":"67890"}}}
```

Resultado esperado: status success y metadata con topic, partition y offset. Anota la partición y el offset del primer mensaje.

### 5.3. Buscar por clave

Herramienta `kafka_search_messages`:

```json
{"topic":"mcp-manual-test-001","key":"12345","lookback_minutes":60}
```

Resultado esperado: una coincidencia con key 12345, orderId 12345 y status CREATED.

### 5.4. Buscar por campo JSON

```json
{"topic":"mcp-manual-test-001","field":"orderId","value":"12345","lookback_minutes":60}
```

Prueba también un campo anidado:

```json
{"topic":"mcp-manual-test-001","field":"order.id","value":"12345"}
```

Ambas búsquedas deben devolver el primer evento.

### 5.5. Buscar por texto

```json
{"topic":"mcp-manual-test-001","text":"FAILED","lookback_minutes":60}
```

Debe devolver el segundo evento, con key 67890.

### 5.6. Buscar por partición y offset

```json
{"topic":"mcp-manual-test-001","partition":0,"offset":0}
```

Sustituye los números del ejemplo por los valores reales devueltos en 5.2. Debe devolver exactamente el registro indicado, sin aplicar la ventana temporal.

### 5.7. Leer mensajes recientes y comprobar ausencia de coincidencias

```json
{"topic":"mcp-manual-test-001","lookback_minutes":15,"limit":10}
```

Deben aparecer ambos eventos si acabas de publicarlos. El orden entre particiones no está garantizado.

```json
{"topic":"mcp-manual-test-001","key":"no-existe","lookback_minutes":60}
```

Resultado esperado: matches vacío y complete true si se ha recorrido toda la ventana. Si complete es false, revisa stop_reason: puede haber terminado por timeout o límites de búsqueda. Un resultado parcial vacío no demuestra que un evento no exista.

### 5.8. Limpiar

Solo elimina el topic temporal que has creado tú:

```json
{"name":"mcp-manual-test-001"}
```

Ejecuta estos argumentos con `kafka_delete_topic`. Comprueba con `kafka_list_topics` que el topic desaparece (la eliminación puede tardar unos instantes).

## 6. Diagnóstico si falla

| Síntoma | Comprobación |
| --- | --- |
| SSL al instalar paquetes | Consultar la sección Build troubleshooting del README. |
| Puerto ocupado | PowerShell: `Get-NetTCPConnection -LocalPort 8888,9092 -State Listen` |
| Kafka unhealthy | `docker-compose logs --tail=200 kafka` |
| MCP no arranca | `docker-compose logs --tail=200 kafka-mcp` |
| Inspector no conecta | Verificar puerto 8888, URL completa /mcp y Streamable HTTP. |
| No aparece la herramienta de búsqueda | Actualizar con git pull y reconstruir con docker-compose up -d --build. |
| No aparece el mensaje | Revisar topic, key, filtro, retención, ventana temporal y complete/stop_reason. |

No borres volúmenes como primer paso de diagnóstico. Guarda el error completo si una prueba falla.

## 7. Detener los servicios

```powershell
docker-compose down
```

Esto mantiene el volumen Kafka. Usa `docker-compose down -v` únicamente si deseas borrar todos los datos locales de Kafka.

## 8. Checklist de validación

- [ ] Docker Compose arranca los dos servicios.
- [ ] Kafka y MCP están healthy.
- [ ] Kafka responde en el puerto 9092.
- [ ] MCP responde en el puerto 8888.
- [ ] El smoke test muestra PASS y termina con código 0.
- [ ] Inspector descubre las siete herramientas (opcional).
- [ ] Las búsquedas manuales devuelven los eventos esperados (opcional).
- [ ] Los topics de prueba se han eliminado.
