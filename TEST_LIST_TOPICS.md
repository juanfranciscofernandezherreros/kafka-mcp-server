# Kafka MCP — Listar todos los topics corporativos

Guía única para Windows. Solo necesitas Docker Desktop, Docker Compose y PowerShell (o CMD). No se utiliza npx, npm, Node.js, MCP Inspector, pip ni Python instalado en Windows. No se modifica la política de ejecución de PowerShell.

## 1. Configuración inicial (una sola vez)

Abre PowerShell en el repositorio y ejecuta:

```powershell
git pull
```

Conserva tu fichero local .env junto a docker-compose.rest.yml. Debe contener la URL completa del REST Proxy que utilizabas en rest.proxy.url:

```dotenv
KAFKA_REST_TOPICS_URL=https://TU-REST-PROXY-CORPORATIVO/topics
KAFKA_REST_IGNORE_SSL=false
```

Usa la misma URL que funciona en devtools-kafka; puedes indicar la base o la URL terminada en /topics (se añade automáticamente si falta). No publiques .env en Git. No necesitas Schema Registry para esta operación. Arranca Docker Desktop y conéctate a la red corporativa o VPN autorizada.

## Compatibilidad con devtools-kafka

La llamada de listado se ha adaptado a partir de [KafkaRestProxyClientService.java](https://github.com/juanfranciscofernandezherreros/devtools-kafka/blob/HEAD/source/src/main/java/com/devkafka/client/KafkaRestProxyClientService.java) y [HttpClientFactory.java](https://github.com/juanfranciscofernandezherreros/devtools-kafka/blob/HEAD/source/src/main/java/com/devkafka/client/HttpClientFactory.java): GET /topics, Accept: application/vnd.kafka.v2+json, application/vnd.kafka+json, application/json, respuesta HTTP 200 y array JSON de nombres. Se mantiene la opción SSL explícita del BAT (equivalente a permitir certificados no confiables en el cliente Java) y la compatibilidad adicional con paginación v3. No se añade Java ni dependencias. El cliente Python utiliza HTTP/1.1; no es una copia del transporte Java ni de su almacén de certificados.

Por defecto se respetan los proxies del entorno del contenedor (`KAFKA_REST_PROXY_MODE=environment`). Si devtools-kafka funciona mediante conexión directa y tu organización autoriza esa ruta, puedes establecer `KAFKA_REST_PROXY_MODE=direct` en el .env. No se cambia automáticamente la ruta de red ni se prueban rutas alternativas. El BAT recrea el contenedor para aplicar los cambios. Docker puede tener DNS, proxy y confianza TLS distintos de Java en Windows.

## 2. Ejecutar todo desde PowerShell

Si tienes autorizada la excepción SSL para el certificado autofirmado del REST Proxy, ejecuta:

```powershell
.\listar_topics.bat --ignore-ssl
```

Este parámetro desactiva expresamente la verificación del certificado para el REST Proxy durante esta ejecución y reduce la seguridad TLS. No cambia la configuración de Windows, Docker, pip ni el fichero .env. Si la excepción no está autorizada, utiliza la CA corporativa de confianza y ejecuta:

```powershell
.\listar_topics.bat --verify-ssl
```

Sin parámetros, el BAT respeta la configuración de .env o de la sesión, con verificación activada por defecto. No hay que ejecutar otros comandos para arrancar y listar una vez configurada la URL. El BAT también funciona desde CMD o con la ruta completa; utiliza la carpeta donde está guardado.

El BAT realiza automáticamente:

0. Antes de ejecutar cualquier comando Docker, muestra `Kafka MCP - Windows Java versus Docker comparison v3` y ejecuta la llamada Java original (HttpClient/TrustManager y Accept de devtools-kafka). Muestra la versión Java, el resultado HTTP o la excepción y el código de salida. Si Java no está disponible, lo indica explícitamente y continúa. No requiere instalar Java ni Maven si ya tienes un JDK 17 o posterior.
1. Comprueba Docker Desktop, Compose y la configuración REST.
2. Detiene el servicio MCP local anterior para liberar el puerto 8888, sin borrar datos.
3. Arranca y recrea el MCP REST con la imagen Python existente, sin build ni pull.
4. Espera a que MCP responda y verifica la variable SSL dentro del contenedor.
5. Invoca kafka_list_topics a través de MCP Streamable HTTP e imprime todos los nombres visibles según tus permisos.

El MCP permanece en ejecución en http://localhost:8888/mcp. Es de solo lectura y solo realiza GET al REST Proxy corporativo; no crea, elimina ni modifica topics.

## 3. Contar mensajes de todos los topics (nuevo BAT)

Conserva el mismo .env y el mismo modo SSL que ya funciona. Desde PowerShell:

```powershell
git pull
.\contar_mensajes.bat
```

Si tienes autorizada la excepción SSL y la utilizabas en el listado anterior:

```powershell
.\contar_mensajes.bat --ignore-ssl
```

Es equivalente a .\listar_topics.bat --count --ignore-ssl. El BAT arranca el mismo MCP REST, conserva el diagnóstico Java y consulta los topics uno por uno, mostrando el avance sin esperar al resultado global. No se instala nada, no se construye ninguna imagen y no se cambia la configuración de red. El listado antiguo sigue funcionando sin --count.

Ejemplo ficticio:

```text
Total topics: 3
TOPIC | PARTITIONS | ESTIMATED MESSAGES
customers | 2 | 100
orders | 3 | 1500
payments | 1 | 0
Counted topics: 3/3
Total estimated messages: 1600
PASS: Kafka offset counts via MCP
```

Para consultar un solo topic y mostrar sus particiones con el MCP ya arrancado:

```powershell
docker-compose -p kafka-rest -f docker-compose.rest.yml exec -T kafka-mcp python /app/list_rest_topics.py --topic orders
```

Herramientas MCP:

| Herramienta | Argumentos | Resultado |
| --- | --- | --- |
| kafka_list_topics | {} | Todos los nombres visibles |
| kafka_count_messages | {"topic":"orders"} | Estimación total y detalle de offsets |
| kafka_get_topic_partitions | {"topic":"orders"} | Particiones, offsets y estimación |
| kafka_count_all_topics | {} | Estimaciones de todos los topics, con resultados parciales explícitos |

Se utiliza exclusivamente GET de REST Proxy v2: /topics/{topic}/partitions y /topics/{topic}/partitions/{partition}/offsets. Referencia: [Confluent REST Proxy API v2](https://docs.confluent.io/platform/current/kafka-rest/api.html). No se crea un consumidor ni se lee el contenido de mensajes, no se consultan esquemas ni se escriben datos.

La estimación es la suma de end_offset - beginning_offset de cada partición, no el total histórico publicado ni necesariamente el número exacto de registros retenidos. La compactación, las transacciones y los huecos entre offsets pueden producir diferencias; tampoco es una instantánea simultánea.

Si algún endpoint no existe, está prohibido (403/404), devuelve datos inválidos o no responde, se muestra N/A para ese topic y se continúa con los demás. En ese caso se muestra un subtotal conocido, nunca un total global ficticio, y el BAT termina con código 1. Un topic vacío correctamente medido devuelve 0. Se utiliza un presupuesto aproximado de 90 segundos por topic; la herramienta de lote MCP tiene 90 segundos para todo el lote y puede devolver status partial. El BAT consulta individualmente para evitar ese límite global. Los tiempos de red pueden superar el presupuesto.

El REST Proxy debe permitir los endpoints de particiones y offsets v2. Haber listado los topics no demuestra que esas rutas estén habilitadas. Si no lo están, se necesita acceso autorizado a esos endpoints o una alternativa de administración Kafka.

## 4. Resultado esperado del listado sin recuento

Ejemplo ficticio:

```text
PASS: MCP is running; kafka_list_topics is available
KAFKA_REST_IGNORE_SSL=true
Total topics: 3
customers
orders
payments
PASS: kafka_list_topics via REST Proxy
SUCCESS: Topic listing completed. REST MCP remains running.
```

Consulta el código de salida inmediatamente después:

```powershell
$LASTEXITCODE
```

0 indica éxito; 1 indica fallo; 2 indica argumentos incorrectos. Un resultado válido puede contener cero topics. El BAT no imprime SUCCESS si falla la consulta.

## 5. Si aparece un error

El error de la prueba anterior era SSL: CERTIFICATE_VERIFY_FAILED / self-signed certificate después de que MCP mostrase PASS. Esto confirma que el MCP arrancó y que falló la validación del certificado del REST Proxy.

Si está autorizada la excepción, ejecuta directamente:

```powershell
.\listar_topics.bat --ignore-ssl
```

Comprueba que se imprime KAFKA_REST_IGNORE_SSL=true. El BAT recrea el contenedor automáticamente y comprueba el valor. No basta con modificar .env o reiniciar el contenedor anterior. Si el error persiste, puede tratarse de negociación TLS, mTLS o un proxy de red.

| Error | Solución |
| --- | --- |
| Checking Docker Desktop | Arranca Docker Desktop y comprueba Docker Compose. |
| Checking REST configuration | Revisa la URL completa en .env. |
| Starting REST MCP / imagen no disponible | El BAT no descarga imágenes. Ejecuta docker images y configura KAFKA_REST_PYTHON_IMAGE con una imagen Python 3.11 disponible y aprobada, o consigue la imagen desde el registro autorizado. |
| Puerto 8888 ocupado | Comprueba qué otro proceso lo utiliza. |
| HTTP 401 / 403 | Revisa permisos o requisitos de autenticación autorizados. |
| HTTP 404 | Revisa la URL /topics. |
| DNS / timeout | Comprueba la red corporativa, VPN y acceso desde Docker Desktop. |
| Unexpected topics response | Comprueba el formato de respuesta del REST Proxy. |

La comparación Java se ejecuta **siempre antes de Docker**, incluso si Docker no arranca. Lee las variables de la sesión (incluido --ignore-ssl) y los valores literales de .env, sin depender de una tubería CMD ni de un contenedor iniciado. Usa la misma URL y configuración SSL que Compose para un .env sencillo; las expresiones con interpolación no se admiten en la prueba Java. No muestra la URL ni el cuerpo. Si el listado falla, el BAT muestra además la versión TLS, el valor SSL y la presencia de proxy HTTPS dentro de Docker. El código de salida Java aparece al principio y en el resumen final.

- WINDOWS JAVA: HTTP 200 y fallo del MCP: el acceso desde Windows funciona, pero hay que investigar Docker/Python, configuración de proxy, TLS o formato de respuesta. El HTTP 200 no valida el cuerpo ni sustituye el listado MCP.
- WINDOWS JAVA: excepción SSL o error de conexión: comprobar la configuración efectiva del JDK, la red y el certificado.
- `WINDOWS JAVA: Java unavailable`: no se ha ejecutado Java; comprueba el JDK que utilizabas en devtools-kafka (JAVA_HOME o PATH). No se instala nada. Código 3 indica comparación no disponible; si el lanzador Java falla, se muestra su código real.
- Si no aparece `JAVA FIRST` al principio, no estás ejecutando el BAT actualizado. Haz git pull desde la raíz y ejecuta .\\listar_topics.bat --ignore-ssl si la excepción está autorizada.

El BAT conserva el código de error del listado. Comparte las líneas ERROR, DIAGNOSTIC, WINDOWS JAVA y el error original, sin datos internos. No es necesario repetir manualmente comandos SSL.

El BAT muestra los últimos logs cuando falla. Para consultarlos de nuevo:

```powershell
docker-compose -p kafka-rest -f docker-compose.rest.yml logs --tail=100 kafka-mcp
```

Puedes sustituir docker-compose por docker compose. No publiques logs con información interna. La excepción SSL solo afecta al REST Proxy y no corrige errores de descarga de imágenes Docker.

## Prueba de regresión opcional (sin red corporativa)

Con el MCP arrancado por el BAT, ejecuta:

```powershell
docker-compose -p kafka-rest -f docker-compose.rest.yml exec -T kafka-mcp python /app/scripts/test_rest_compat.py
```

Comprueba el GET y la cabecera Accept, la normalización de /topics, los códigos HTTP, la paginación la configuración del contexto SSL, el recuento por particiones, los offsets inválidos y los totales parciales mediante un servidor HTTP local simulado. No consulta el Kafka corporativo ni instala paquetes.

## 6. Detener el MCP

```powershell
docker-compose -p kafka-rest -f docker-compose.rest.yml down
```

## 7. Otros archivos y modo local de desarrollo

El modo REST usa docker-compose.rest.yml, rest_server.py y scripts/list_rest_topics.py. No depende del SDK MCP ni instala paquetes; implementa un subconjunto de Streamable HTTP en modo JSON sin sesiones.

Se conserva el modo Kafka local original (fork de [Joel-hanson/kafka-mcp-server](https://github.com/Joel-hanson/kafka-mcp-server)), con docker-compose.yml, Dockerfile, server.py, kafka_utils.py y kafka_search.py. Solo para desarrollo, después de detener el MCP REST:

```powershell
docker-compose up -d --build
Get-Content -Raw .\scripts\smoke_test.py | docker-compose exec -T kafka-mcp python -
```

La prueba local crea y elimina un topic temporal y verifica la búsqueda por clave, JSON, texto y offset. No se debe ejecutar contra el clúster corporativo. El modo local conserva también scripts/manual_mcp.py y scripts/test_list_topics.py; este último admite --read-only para no modificar topics. El broker local guarda sus datos en el volumen kafka-data; no borres volúmenes como primer paso de diagnóstico. Las búsquedas locales son acotadas, no indexadas, y un resultado parcial no demuestra ausencia de eventos.

El modo local puede requerir una descarga de dependencias para construir su imagen; no es necesaria para el BAT REST. Mantén los puertos locales y no publiques credenciales.

**Estado:** el usuario ha confirmado el listado de topics. El nuevo recuento y su BAT necesitan validarse desde la red corporativa con los endpoints de offsets. Los nombres de ejemplo no corresponden a topics consultados.
