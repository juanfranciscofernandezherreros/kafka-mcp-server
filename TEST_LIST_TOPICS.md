# Listar todos los topics del Kafka corporativo mediante MCP

Esta guía utiliza el Kafka REST Proxy que has indicado, no el broker Kafka local. El MCP realiza una petición HTTP GET al endpoint de topics y devuelve todos los nombres que la API permite consultar, ordenados y sin duplicados. No crea ni elimina topics, no publica mensajes y no necesita Schema Registry para esta operación.

**IMPORTANTE: esta prueba se realiza únicamente con Docker Desktop, Docker Compose y PowerShell (o CMD). NO ejecutar npx, npm ni MCP Inspector. No instalar Node.js ni Python en Windows, ni cambiar las directivas de ejecución. Python ya está instalado dentro del contenedor.**

## 1. Configuración local (Windows)

Actualiza tu repositorio:

```powershell
git pull
```

Crea o edita el fichero .env en la raíz (junto a docker-compose.yml). Si ya tienes PIP_TRUSTED_HOST u otras variables, consérvalas. El fichero .env está ignorado por Git.

```dotenv
KAFKA_REST_TOPICS_URL=https://TU-REST-PROXY-CORPORATIVO/topics
KAFKA_REST_IGNORE_SSL=false
```

Sustituye el valor de KAFKA_REST_TOPICS_URL por la URL completa que habías indicado en rest.proxy.url, incluyendo /topics. No añadas /topics por segunda vez. Las direcciones corporativas no se incluyen en esta versión del documento porque el repositorio es público; las versiones antiguas todavía pueden contenerlas.

La configuración anterior del fichero se corresponde con:

| Propiedad original | Configuración nueva |
| --- | --- |
| rest.proxy.url | KAFKA_REST_TOPICS_URL |
| ignore.ssl | KAFKA_REST_IGNORE_SSL |
| schema.registry.url | No se necesita para listar topics |
| schema.url.prefix | No se necesita para listar topics |

Por defecto se verifica el certificado HTTPS del REST Proxy. Si no puedes instalar certificados y tu organización permite expresamente desactivar la verificación, cambia KAFKA_REST_IGNORE_SSL a true en el .env. Esto reduce la seguridad de la conexión; no es necesario para MCP local. PIP_TRUSTED_HOST es una variable distinta, usada solamente durante la instalación de paquetes Python. No publiques tu .env ni credenciales.

Conéctate a la red corporativa o VPN autorizada si el endpoint lo requiere. No se ha configurado autenticación adicional (tokens, SSO, mTLS), ya que no se han proporcionado esos requisitos. Si el proxy responde 401/403, consulta la configuración de acceso autorizada.

## 2. Arrancar solo el MCP REST

Si el MCP local anterior está funcionando en el puerto 8888, detén únicamente ese servicio:

```powershell
docker-compose stop kafka-mcp
```

Arranca el nuevo modo con un proyecto Compose independiente:

```powershell
docker-compose -p kafka-rest -f docker-compose.rest.yml up -d --build
docker-compose -p kafka-rest -f docker-compose.rest.yml ps
```

Se levanta únicamente kafka-mcp. No se necesita un broker local ni acceder al puerto 9092. El endpoint MCP es http://localhost:8888/mcp. Los puertos se publican solo en loopback. En Compose v2 puedes usar docker compose en lugar de docker-compose.

Si el build falla por SSL al descargar dependencias, consulta [Build troubleshooting](README.md#build-troubleshooting). La variable KAFKA_REST_IGNORE_SSL solo afecta a las consultas del REST Proxy, no a pip.

## 3. Obtener todos los topics mediante MCP

Este es el comando principal de la prueba. Se ejecuta directamente en PowerShell, desde la raíz del repositorio. No requiere instalar ni ejecutar ningún programa adicional en Windows. El script utiliza el Python del contenedor y llama al MCP real por HTTP.

PowerShell:

```powershell
Get-Content -Raw .\scripts\list_rest_topics.py | docker-compose -p kafka-rest -f docker-compose.rest.yml exec -T kafka-mcp python -
$LASTEXITCODE
```

CMD:

```cmd
docker-compose -p kafka-rest -f docker-compose.rest.yml exec -T kafka-mcp python - < scripts\list_rest_topics.py
echo %ERRORLEVEL%
```

El script abre una sesión MCP Streamable HTTP, descubre la herramienta kafka_list_topics y la invoca con argumentos vacíos. Imprime todos los nombres recibidos, sin límite de resultados impuesto por el cliente, y su cantidad total.

Ejemplo ficticio de salida esperada:

```text
Total topics: 3
customers
orders
payments
PASS: kafka_list_topics via REST Proxy
```

El código de salida debe ser 0. Si la API devuelve una lista vacía correctamente, el total será 0. Si la API falla, el script termina con error en lugar de presentar una lista vacía como resultado válido.

Para guardar el resultado en Windows:

```powershell
Get-Content -Raw .\scripts\list_rest_topics.py | docker-compose -p kafka-rest -f docker-compose.rest.yml exec -T kafka-mcp python - | Tee-Object -FilePath topics.txt
```

Mantén el fichero topics.txt en local; puede contener información interna.

## 4. Prueba manual opcional desde Docker (sin Inspector)

```powershell
docker-compose -p kafka-rest -f docker-compose.rest.yml cp scripts/manual_mcp.py kafka-mcp:/tmp/manual_mcp.py
docker-compose -p kafka-rest -f docker-compose.rest.yml exec kafka-mcp python /tmp/manual_mcp.py
```

Escribe kafka_list_topics, pulsa Enter y después introduce {}. La respuesta será JSON con status, count y topics. Escribe exit para salir.

## 5. Diagnóstico

```powershell
docker-compose -p kafka-rest -f docker-compose.rest.yml logs --tail=100 kafka-mcp
```

| Error | Qué revisar |
| --- | --- |
| KAFKA_REST_TOPICS_URL not set | Nombre y contenido del .env. |
| Connection refused / timeout | Acceso desde Docker Desktop, VPN, DNS y proxy corporativos. |
| CERTIFICATE_VERIFY_FAILED | Confianza TLS del REST Proxy; consulta la política corporativa antes de activar la excepción SSL. |
| HTTP 401 / 403 | Permisos o autenticación requeridos por el REST Proxy. |
| HTTP 404 | Comprueba que has usado la URL completa del endpoint /topics. |
| Unexpected topics response | El servidor no devolvió el JSON esperado del REST Proxy. |
| Not the read-only REST MCP | Comprueba que estás usando docker-compose.rest.yml y no el MCP del broker local. |

El adaptador admite el array de nombres de REST Proxy v2 y el formato de objetos de v3 con paginación del mismo origen. Ante una respuesta no reconocida, un límite técnico o una página fallida, devuelve un error y no simula un listado completo. Solo puede listar los topics visibles con tus permisos. No consulta Schema Registry.

## 6. Detener o volver al Kafka local

```powershell
docker-compose -p kafka-rest -f docker-compose.rest.yml down
```

Para volver al broker local:

```powershell
docker-compose up -d
```

Las pruebas de creación, publicación, búsqueda y eliminación del broker local siguen documentadas en [TESTING.md](TESTING.md). No las ejecutes contra el clúster corporativo.

La conexión real con la infraestructura corporativa debe comprobarse desde tu equipo. Los resultados de ejemplo no corresponden a una consulta ejecutada contra tu clúster.
