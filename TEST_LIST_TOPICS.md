# Listar todos los topics del Kafka corporativo mediante MCP

Solo necesitas Docker Desktop, Docker Compose y PowerShell o CMD. No se utiliza npx, npm, Inspector, pip ni Python instalado en Windows. El modo REST no construye imágenes ni instala paquetes. Es de solo lectura.

## 1. Configuración

Desde la raíz del repositorio:

```powershell
git pull
```

En el fichero local .env (junto a docker-compose.rest.yml), configura la URL completa de tu REST Proxy, incluyendo /topics:

```dotenv
KAFKA_REST_TOPICS_URL=https://TU-REST-PROXY-CORPORATIVO/topics
KAFKA_REST_IGNORE_SSL=false
```

Utiliza la URL corporativa original que tenías en rest.proxy.url. No la publiques en Git. No necesitas Schema Registry para listar topics.

Si no puedes instalar certificados y tu organización permite expresamente desactivar su verificación para este endpoint, configura KAFKA_REST_IGNORE_SSL=true. Esto reduce la seguridad TLS. Conéctate a la VPN o red autorizada. El MCP local utiliza HTTP, no certificados.

## 2. Arrancar el MCP

Si el servicio local antiguo ocupa el puerto 8888, detenlo:

```powershell
docker-compose stop kafka-mcp
```

Arranca el nuevo modo REST (sin build ni pip):

```powershell
docker-compose -p kafka-rest -f docker-compose.rest.yml up -d --force-recreate
docker-compose -p kafka-rest -f docker-compose.rest.yml ps
```

Si usas Compose v2, puedes reemplazar docker-compose por docker compose. El contenedor debe aparecer en ejecución y healthy. No se arranca ningún broker local. El servidor escucha en http://localhost:8888/mcp.

Si Docker falla al descargar la imagen base por SSL, usa una imagen Python 3.11 ya disponible y autorizada (consulta docker images), o solicita el acceso al registro aprobado. Puedes indicar su nombre exacto con KAFKA_REST_PYTHON_IMAGE en .env. Esto es independiente de los certificados del REST Proxy. No hay descargas de paquetes Python en este modo.

## 3. Listar todos los topics

### 3.1. Comprobar la configuración SSL antes de consultar Kafka

La configuración original indicaba `ignore.ssl=true`. Si tu organización autoriza expresamente esa excepción y no puedes instalar certificados, establece `KAFKA_REST_IGNORE_SSL=true` en `.env` y ejecuta estos comandos en PowerShell para asegurar que llega al contenedor:

```powershell
$env:KAFKA_REST_IGNORE_SSL="true"
docker-compose -p kafka-rest -f docker-compose.rest.yml up -d --force-recreate
docker-compose -p kafka-rest -f docker-compose.rest.yml exec -T kafka-mcp printenv KAFKA_REST_IGNORE_SSL
```

La última línea debe devolver `true`. La variable de PowerShell prevalece sobre `.env`. No basta con reiniciar el contenedor tras cambiar `.env`; hay que recrearlo. En CMD, sustituye la primera línea por `set "KAFKA_REST_IGNORE_SSL=true"`. No hay que reconstruir imágenes ni instalar paquetes.

La excepción reduce la seguridad TLS y solo afecta a la verificación del certificado del REST Proxy. No resuelve errores de negociación TLS, mTLS ni permisos. Si no está autorizada, utiliza una CA o un proxy aprobado.

### 3.2. Comprobar MCP sin llamar al Kafka corporativo

Ejecuta los comandos de los apartados 3.2 y 3.3 directamente en PowerShell o CMD. No copies archivos, no uses tuberías, no necesitas instalar nada. El script ya está montado en /app/list_rest_topics.py.

Primero comprueba que MCP funciona sin llamar al Kafka corporativo:

```powershell
docker-compose -p kafka-rest -f docker-compose.rest.yml exec -T kafka-mcp python /app/list_rest_topics.py --tools-only
```

Resultado esperado:

```text
PASS: MCP is running; kafka_list_topics is available
```

### 3.3. Consultar todos los topics reales

Si la comprobación anterior funciona, ejecuta:

```powershell
docker-compose -p kafka-rest -f docker-compose.rest.yml exec -T kafka-mcp python /app/list_rest_topics.py
```

Ejemplo ficticio de respuesta:

```text
Total topics: 3
customers
orders
payments
PASS: kafka_list_topics via REST Proxy
```

El cliente inicializa MCP por HTTP, descubre la herramienta kafka_list_topics y la ejecuta. El servidor realiza GET al REST Proxy corporativo y devuelve todos los topics visibles con tus permisos, ordenados y sin duplicados. No crea ni elimina nada.

## 4. Si falla el punto 3

### Solución al error SSL de certificado autofirmado

En la prueba de Windows se ha observado `PASS: MCP is running; kafka_list_topics is available`, seguido de `SSL: CERTIFICATE_VERIFY_FAILED` / `self-signed certificate` al listar topics. Esto confirma que MCP arranca correctamente y que falla la validación del certificado HTTPS del REST Proxy.

Si la excepción SSL está autorizada por tu organización, ejecuta estas cuatro líneas en la misma ventana de PowerShell, desde la raíz del repositorio:

```powershell
$env:KAFKA_REST_IGNORE_SSL="true"
docker-compose -p kafka-rest -f docker-compose.rest.yml up -d --force-recreate
docker-compose -p kafka-rest -f docker-compose.rest.yml exec -T kafka-mcp printenv KAFKA_REST_IGNORE_SSL
docker-compose -p kafka-rest -f docker-compose.rest.yml exec -T kafka-mcp python /app/list_rest_topics.py
```

Comprueba que la tercera línea devuelve `true` antes de ejecutar la cuarta. Para conservar la configuración en futuras sesiones, establece también `KAFKA_REST_IGNORE_SSL=true` en el fichero local `.env`, siempre que esté autorizado. No necesitas instalar certificados para esta excepción, ni usar npx, npm, pip o reconstruir imágenes. La excepción reduce la seguridad TLS; si no está autorizada, utiliza la CA corporativa de confianza. La corrección todavía debe validarse en tu red.

### Otros errores y logs

```powershell
docker-compose -p kafka-rest -f docker-compose.rest.yml logs --tail=100 kafka-mcp
```

| Error | Qué revisar |
| --- | --- |
| No such file /app/list_rest_topics.py | Ejecuta git pull y repite el paso 2 con --force-recreate. |
| ModuleNotFoundError: mcp | Estás ejecutando la versión anterior; actualiza y recrea el contenedor REST. La nueva no importa el SDK. |
| Connection refused | Comprueba ps y los logs del contenedor. |
| SSL: CERTIFICATE_VERIFY_FAILED en la consulta | Comprueba la configuración de confianza del REST Proxy. La excepción KAFKA_REST_IGNORE_SSL=true solo puede usarse si está autorizada; recrea el contenedor tras cambiar .env. |
| HTTP 401 / 403 | El proxy puede requerir autenticación o permisos. |
| HTTP 404 | Revisa la URL completa, incluido /topics. |
| DNS / timeout | Comprueba la VPN, DNS y acceso desde Docker Desktop. |
| Unexpected topics response | El endpoint no devuelve el JSON esperado del REST Proxy. |

Si --tools-only funciona y el listado falla, MCP está arrancado y el problema está en la consulta al REST Proxy o su respuesta. Si persiste el error SSL incluso cuando `printenv` devuelve `true`, conserva el error exacto (sin credenciales ni datos sensibles) y los logs: puede tratarse de un problema de negociación TLS, mTLS o del proxy de red y no de la validación del certificado.

## 5. Detener

```powershell
docker-compose -p kafka-rest -f docker-compose.rest.yml down
```

El broker local y sus pruebas están documentados en [TESTING.md](TESTING.md). No ejecutes esas pruebas de creación o eliminación contra el clúster corporativo.

Esta implementación utiliza un subconjunto de MCP Streamable HTTP en modo JSON sin sesiones, para la herramienta de listado. Los ejemplos de topics no son datos reales. La conexión corporativa debe validarse desde tu red.
