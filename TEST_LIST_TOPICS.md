# Kafka MCP — Listar todos los topics corporativos

Guía única para Windows. Solo necesitas Docker Desktop, Docker Compose y PowerShell (o CMD). No se utiliza npx, npm, Node.js, MCP Inspector, pip ni Python instalado en Windows. No se modifica la política de ejecución de PowerShell.

## Diagnóstico si solo funciona Topics

Actualiza el repositorio y ejecuta el nuevo BAT con la configuración SSL que ya utilizas (la excepción requiere autorización):

~~~powershell
git pull
.\diagnosticar_kafka.bat --ignore-ssl
~~~

También puedes abrir kafka_ui.bat y seleccionar Diagnóstico > Comprobar conexiones y permisos. Introduce un topic conocido o deja vacío para elegir el primer topic no interno. Se comprueban GET de topics, particiones, offsets de una partición, subjects y REST v3. No se crean consumidores, no se consumen registros ni se publica nada. Los resultados incluyen HTTP y, cuando existe, el error_code numérico de Kafka. No devuelven URLs completas ni cuerpos de error.

- Schema Registry not_configured: añade KAFKA_SCHEMA_REGISTRY_URL al .env local con la URL real de devtools-kafka (schema.registry.url, incluyendo /apis/ccompat/v7/subjects). Se utiliza Accept: application/json, igual que el cliente Java.
- REST v3 not_configured: añade KAFKA_ADMIN_CLUSTER_URL con la URL real del recurso de clúster autorizado. La prueba de descubrimiento intenta la ruta estándar en el mismo REST Proxy; si no está disponible, pide la URL al administrador. No selecciona automáticamente un clúster.
- HTTP 401/403: revisa autenticación y permisos; no intentes saltar las restricciones.
- HTTP 404: comprueba ruta, versión y habilitación del endpoint. 40403 durante lectura indica consumidor no encontrado; revisa afinidad de ingress. El cliente conserva cookies de sesión en cada operación.
- HTTP 406/415/422 en lectura: comprueba formato real de serialización y formatos admitidos por el REST Proxy. No se cambia automáticamente el formato.
- Las lecturas ahora identifican el paso create_consumer, assign_partitions, seek_offsets o read_records que falla. Para verificarlo, prueba Últimos mensajes en un topic conocido y con su formato real; el diagnóstico GET no prueba consumidores ni publicación.

Comparte únicamente las filas de estado y los códigos de error (oculta nombres internos si procede). El éxito de topics no implica que el resto de rutas estén expuestas. Las correcciones requieren recrear Docker con el BAT y validar desde tu red corporativa.

## Interfaz web local

Desde PowerShell, con el .env que ya funciona:

~~~powershell
git pull
.\kafka_ui.bat
~~~

Si la excepción SSL está autorizada y ya la utilizabas, ejecuta .\kafka_ui.bat --ignore-ssl. El BAT arranca el mismo contenedor, comprueba el MCP y abre http://localhost:8888/ui en el navegador predeterminado. No instala Node.js, npm, paquetes ni imágenes adicionales. El puerto continúa publicado únicamente en loopback.

La interfaz descubre las herramientas reales mediante tools/list, crea formularios según sus esquemas y ejecuta tools/call. Permite buscar topics, consultar conteos, leer mensajes, buscar globalmente con continuación automática, consultar esquemas, monitorizar y exportar resultados desde el navegador. Los resultados se muestran con sus estados reales y detalles JSON; no se usan datos ficticios. La publicación exige la misma habilitación y allowlist del servidor, además de confirmación escrita. No habilites escritura en producción. Los datos se mantienen en la página, sin servicios externos ni almacenamiento persistente del navegador; las descargas se guardan donde indique el navegador. La búsqueda global tiene límite de 100 páginas y de resultados retenidos en memoria; detenerla impide pedir nuevas páginas, pero no cancela una llamada al servidor que esté en curso. Los límites, permisos y formatos de las herramientas existentes siguen aplicándose. La UI no sustituye los BAT existentes.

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

El MCP permanece en ejecución en http://localhost:8888/mcp. El listado y recuento son exclusivamente GET y no modifican topics. Las nuevas lecturas usan consumidores temporales y la publicación está desactivada por defecto.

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


## Funcionalidades avanzadas y BAT individuales

El MCP mantiene el modo REST que funciona en Windows. Actualiza con git pull, conserva tu .env y ejecuta el BAT elegido desde PowerShell. Todos usan listar_topics.bat como arranque común, con el diagnóstico Java anterior, Docker sin build ni pull y la configuración SSL que ya tenías. Si utilizabas una excepción SSL autorizada, puedes añadir --ignore-ssl a cualquiera. No se instala ningún paquete, npx, Maven ni herramienta en Windows.

### Menú central

~~~powershell
.\kafka_menu.bat
~~~

Con una excepción SSL autorizada:

~~~powershell
.\kafka_menu.bat --ignore-ssl
~~~

El menú ofrece todas las operaciones. Los BAT individuales abren la operación directamente y solicitan sus argumentos, por lo que no es necesario pasar JSON por la línea de comandos. Para los argumentos JSON key/value, una cadena debe ir entre comillas dobles (por ejemplo "123"); un objeto se introduce como {"id":123}; null representa nulo. Pulsa Enter en argumentos opcionales para usar el valor predeterminado.

| BAT | Herramienta MCP | Operación |
| --- | --- | --- |
| listar_topics.bat | kafka_list_topics | Listado |
| contar_mensajes.bat | kafka_count_messages por topic | Recuento progresivo de todos |
| contar_topic.bat | kafka_count_messages | Recuento de un topic |
| ver_particiones.bat | kafka_get_topic_partitions | Particiones y offsets |
| leer_mensajes.bat | kafka_get_latest_messages | Leer ventana reciente |
| buscar_por_clave.bat | kafka_search_by_key | Clave JSON exacta |
| buscar_por_campo.bat | kafka_search_by_field | Campo JSON, admite rutas como order.id |
| buscar_por_texto.bat | kafka_search_by_text | Texto dentro del valor |
| buscar_por_fecha.bat | kafka_search_by_date | Filtrar por fecha, con timestamp del broker o del payload |
| buscar_todos_topics.bat | kafka_search_all_topics | Buscar en todos los topics visibles, por lotes |
| leer_por_offset.bat | kafka_get_message | Partición y offset exactos |
| exportar_mensajes.bat | kafka_export_messages | Exportación JSON o CSV |
| listar_schemas.bat | kafka_list_schemas | Subjects del registry |
| consultar_schema.bat | kafka_get_schema | Subject y versión |
| versiones_schema.bat | kafka_schema_versions | Versiones disponibles |
| comparar_schemas.bat | kafka_compare_schemas | Diferencias estructurales |
| configuracion_topic.bat | kafka_get_topic_config | Configuración REST v3 |
| listar_consumidores.bat | kafka_list_consumer_groups | Grupos REST v3 |
| consumer_lag.bat | kafka_get_consumer_lag | Lag de un grupo REST v3 |
| ritmo_publicacion.bat | kafka_get_message_rate | Crecimiento de offsets por segundo |
| monitorizar_kafka.bat | kafka_monitor | Recuento y dashboard HTML |
| generar_dummy_avro.bat | kafka_generate_dummy | Key/value sintéticos |
| validar_avro.bat | kafka_validate_avro | Validación de subconjunto Avro |
| publicar_avro.bat | kafka_send_avro_message | Publicación explícita de un registro |

Ejemplos (si no necesitas la excepción SSL, omite ese parámetro):

~~~powershell
.\leer_mensajes.bat --ignore-ssl
.\buscar_por_campo.bat --ignore-ssl
.\listar_schemas.bat --ignore-ssl
.\monitorizar_kafka.bat --ignore-ssl
~~~

### Lectura y búsqueda: alcance real

Las lecturas utilizan REST Proxy v2, con un consumidor temporal de nombre aleatorio, asignación manual de particiones, seek y auto.commit.enable=false. No utilizan grupos de aplicaciones ni confirman offsets. Crean y eliminan una instancia temporal en el REST Proxy: no son peticiones exclusivamente GET. Si la eliminación falla, se informa en cleanup_warning; un timeout puede dejar una instancia hasta su caducidad.

Los valores predeterminados son format=avro, limit=10 y scan_offsets=1000 por partición. Puedes elegir json, binary, jsonschema o protobuf si corresponde a la serialización real. Binary se devuelve codificado según REST Proxy. Máximo 100 resultados, 10.000 offsets por partición de ventana, aproximadamente 10.000 registros inspeccionados y presupuesto de 85 segundos más limpieza. La consulta puede detenerse por tiempo, tamaño de respuesta, límite o polls vacíos.

El resultado indica complete, stop_reason y offset_ranges. Un resultado parcial, vacío o sin coincidencias no prueba que el evento no exista fuera de la ventana. La consulta de últimos mensajes usa timestamps cuando existen; si no existen, utiliza offsets de cada partición y no garantiza orden cronológico global.

Para buscar entre fechas, introduce start y end en ISO 8601 con zona horaria (por ejemplo 2026-01-01T00:00:00Z). El intervalo incluye start y excluye end. REST v2 normalmente no devuelve timestamps del broker; en ese caso indica opcionalmente timestamp_field, por ejemplo event.createdAt, si el mensaje contiene una fecha ISO 8601 con zona o milisegundos Unix. Si faltan timestamps, la búsqueda informa de resultado parcial; nunca inventa fechas.

Se necesita permiso de lectura y creación de consumidores temporales, además de acceso a particiones y offsets. REST Proxy mantiene consumidores en una instancia concreta: si el ingress reparte llamadas sin afinidad, puede fallar con 404. No se siguen URLs de otro origen ni se intenta acceder a hosts internos devueltos por el servidor. No cambies permisos o rutas sin autorización.

### Búsqueda global en todos los topics

~~~powershell
.\buscar_todos_topics.bat --ignore-ssl
~~~

Omite --ignore-ssl si no necesitas esa excepción autorizada. También está en la opción 24 del menú central. No pide el nombre de un topic; solicita el tipo de búsqueda (key, field, text o date). Para key y field introduce un valor JSON exacto: "123" es texto y 123 es número. Para text introduce texto directamente. Para field especifica la ruta JSON (por ejemplo transactionId); para date introduce dos fechas ISO con zona horaria y opcionalmente el campo de timestamp.

Pulsa Enter en topic_prefix para recorrer todos los topics visibles, o indica un prefijo para limitar la búsqueda. Por defecto utiliza Avro, los últimos 1000 offsets por partición, hasta 10 coincidencias por topic, lotes de cinco topics y 15 segundos aproximados de consulta por topic más limpieza. Los parámetros opcionales permiten ajustar esos límites. Los formatos pueden diferir entre topics: los errores de deserialización o acceso se muestran individualmente y no se cambia automáticamente de formato.

El BAT recorre los lotes hasta terminar o alcanzar un límite, imprime cada topic, sus coincidencias y el total inspeccionado. Los resultados parciales o errores producen código de salida 1, incluso si hay coincidencias. Una coincidencia incluye topic, partición, offset, key y value, según lo que entregue el REST Proxy. No se publican mensajes ni se confirman offsets. Los consumidores temporales se eliminan al terminar cuando es posible.

La herramienta MCP kafka_search_all_topics admite, por ejemplo, {"mode":"field","field":"transactionId","query":"123456","scan_offsets":1000,"format":"avro"}. Devuelve una página con topics, scanned, match_count y next_after_topic. Para continuar, pasa ese cursor como after_topic con los mismos filtros. El BAT hace esta continuación automáticamente. El listado de topics se obtiene de nuevo en cada página; no es una instantánea del clúster. La búsqueda no está indexada y no garantiza encontrar eventos antiguos, topics no autorizados o mensajes fuera de los límites. Si se alcanza un límite por topic, su cobertura se marca parcial. Evita usar ventanas grandes en clústeres de producción.

### Schema Registry y administración v3

Añade al .env local las URLs autorizadas que ya utilizas en devtools-kafka. No las subas al repositorio.

~~~dotenv
KAFKA_SCHEMA_REGISTRY_URL=https://TU-SCHEMA-REGISTRY/apis/ccompat/v7/subjects
KAFKA_ADMIN_CLUSTER_URL=https://TU-REST-PROXY/kafka/v3/clusters/TU-CLUSTER-ID
KAFKA_ENABLE_WRITE=false
KAFKA_WRITE_TOPICS=
~~~

La URL del registry puede terminar en /subjects o indicar su base. Usa la URL completa del recurso de clúster v3 que realmente exponga tu entorno; no se puede deducir con fiabilidad del endpoint v2 /topics. Schema Registry y v3 son opcionales: no afectan a las operaciones de listado o recuento actuales. Los endpoints nuevos pueden devolver 401, 403 o 404 si no están habilitados. No se han añadido credenciales ni autenticación adicional.

El mismo ajuste TLS/proxy autorizado se utiliza para los endpoints configurados. No desactives la verificación si no está autorizado también para esos servicios.

Para consultar un esquema, introduce el subject exacto (por ejemplo orders-value) y la versión (por defecto latest). La comparación informa campos superiores añadidos, eliminados, modificados y esquemas completos; no certifica compatibilidad evolutiva.

El generador/validador usa los subjects topic-key y topic-value. Es un subconjunto conservador de Avro JSON sin dependencias: primitivas, records, arrays, maps, enums y uniones simples con envoltorio JSON. No es un motor Avro completo; rechaza tipos lógicos, referencias externas, recursión y tipos no soportados (como fixed/bytes). Los esquemas complejos pueden necesitar el motor Avro de devtools-kafka. No se registra ningún esquema al generar o validar.

### Publicación Avro (desactivada por defecto)

Solo en un entorno de prueba autorizado: establece KAFKA_ENABLE_WRITE=true y KAFKA_WRITE_TOPICS con nombres exactos separados por comas. No se aceptan comodines. Después ejecuta publicar_avro.bat. El cliente solicita topic, key, value y la confirmación literal PUBLICAR seguida del nombre del topic. El servidor comprueba de nuevo la opción, la lista permitida y la confirmación; valida el subconjunto Avro y envía un único registro por REST Proxy usando los esquemas actuales. El REST Proxy podría registrar/escribir esquemas como parte de su operación según configuración. Nunca se publica automáticamente al generar, validar o leer.

Si una publicación falla o se pierde la respuesta, comprueba el broker antes de reintentar: el estado puede ser incierto. Vuelve a KAFKA_ENABLE_WRITE=false y recrea el MCP al terminar. Mantén el endpoint local y no habilites publicaciones en producción.

### Exportación y monitorización

Los BAT de exportación y monitorización guardan archivos en exports/ en tu repositorio de Windows. La carpeta está ignorada por Git excepto su marcador. Las exportaciones JSON/CSV contienen datos reales y pueden ser parciales: no las compartas ni subas a Git sin autorización. El HTML del dashboard es estático y no usa recursos de Internet; muestra recuentos estimados de topics y estado parcial si corresponde. Ábrelo localmente en el navegador. El ritmo de publicación es la diferencia entre offsets finales en dos muestras, no una métrica exacta de eventos. Consumer lag y configuración de topics requieren REST v3. La herramienta de monitorización tiene el mismo límite de tiempo de lote que kafka_count_all_topics; para un clúster grande usa contar_mensajes.bat.

### Pruebas sin infraestructura corporativa

Con Docker arrancado y actualizado por cualquiera de los BAT, ejecuta:

~~~powershell
docker-compose -p kafka-rest -f docker-compose.rest.yml exec -T kafka-mcp python /app/scripts/test_rest_compat.py
docker-compose -p kafka-rest -f docker-compose.rest.yml exec -T kafka-mcp python /app/scripts/test_rest_features.py
~~~

Usan servidores HTTP simulados locales. Comprueban offsets, búsqueda y ciclo del consumidor, ausencia de commits, timestamps no disponibles, Avro básico, registro, exportación, argumentos inválidos y publicación desactivada. No publican mensajes reales. Las pruebas nuevas están preparadas; su ejecución local y la validación real de las nuevas rutas quedan pendientes. El listado que ya funcionaba conserva la misma configuración REST.

Referencias: [Confluent REST Proxy v2/v3](https://docs.confluent.io/platform/current/kafka-rest/api.html), [Schema Registry API](https://docs.confluent.io/platform/current/schema-registry/develop/api.html).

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

**Estado:** el usuario confirmó el listado de topics. El recuento y las funcionalidades avanzadas necesitan validarse con los permisos y endpoints de su red corporativa. Los nombres de ejemplo no corresponden a topics consultados.
