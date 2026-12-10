rest.proxy.url=https://rft-confluent-cito-rest-rft-dev-bec.ingress.cph01.ocp.six-group.net/topics
schema.registry.url=https://apicurio-registry-cit-kaas-int.ingress.cph01.ocp.six-group.net/apis/ccompat/v7/subjects
schema.url.prefix=/versions/latest
ignore.ssl=true

# Prueba de listar topics de Kafka mediante MCP

Guía específica para Windows (PowerShell o CMD), sin Inspector, Node.js, npm ni Python instalado en el host. Usa el SDK MCP existente dentro de Docker. El objetivo es validar kafka_list_topics sobre el endpoint Streamable HTTP real.

## 1. Arrancar y comprobar servicios

Desde el directorio del repositorio:

```powershell
git pull
docker-compose up -d
docker-compose ps
```

Si tienes Docker Compose v2, puedes sustituir docker-compose por docker compose. Espera a que kafka y kafka-mcp estén healthy. Si necesitas reconstruir la imagen, utiliza docker-compose up -d --build. Si falla la descarga de paquetes por SSL, consulta [Build troubleshooting](README.md#build-troubleshooting). No necesitas cambiar las directivas de PowerShell.

| Servicio | Dirección |
| --- | --- |
| Kafka desde Windows | localhost:9092 |
| Kafka dentro de Docker | kafka:29092 |
| MCP desde Windows | http://localhost:8888/mcp |

## 2. Listar topics directamente en Kafka (referencia)

```powershell
docker-compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --list
```

Resultado esperado: lista de topics existentes. En un clúster nuevo puede estar vacía. Este comando consulta Kafka directamente; todavía no valida MCP.

## 3. Prueba automática de solo lectura

Copia el script al contenedor que ya está en ejecución:

```powershell
docker-compose cp scripts/test_list_topics.py kafka-mcp:/tmp/test_list_topics.py
docker-compose exec -T kafka-mcp python /tmp/test_list_topics.py --read-only
```

Estos mismos comandos sirven en CMD. Si tu versión de Compose no soporta cp, ejecuta docker-compose ps -q kafka-mcp, copia el ID y ejecuta docker cp scripts/test_list_topics.py ID:/tmp/test_list_topics.py (sustituyendo ID por el valor real).

El script inicializa una sesión MCP, descubre kafka_list_topics y llama a la herramienta con argumentos vacíos. Valida el formato, el orden alfabético, la ausencia de nombres duplicados y los metadatos de particiones/réplicas.

Ejemplo de resultado (puede haber cero topics):

```text
[OK] MCP connection and tool discovery
[OK] Initial listing: 1 topic(s)
  orders: partitions=3, replication=1
PASS: kafka_list_topics (read-only)
```

Comprueba el código de salida inmediatamente después:

PowerShell: `$LASTEXITCODE`

CMD: `echo %ERRORLEVEL%`

Resultado esperado: 0. No crea ni elimina ningún topic.

## 4. Prueba automática completa

Solo en tu clúster local de desarrollo, con el script copiado en el paso anterior:

```powershell
docker-compose exec -T kafka-mcp python /tmp/test_list_topics.py
```

Esta prueba:

1. Conecta al MCP real y descubre las herramientas necesarias.
2. Guarda el listado inicial de topics.
3. Crea dos topics temporales únicos con 1 y 3 particiones, ambos con factor de replicación 1.
4. Consulta repetidamente kafka_list_topics hasta verificar ambos topics y sus metadatos.
5. Comprueba que los topics preexistentes siguen presentes.
6. Elimina únicamente los topics temporales que creó y verifica que ya no aparecen.
7. Devuelve PASS y código 0 solo si finaliza correctamente, incluida la limpieza.

Ejemplo de salida esperada (los nombres llevan un sufijo aleatorio):

```text
[OK] MCP connection and tool discovery
[OK] Initial listing: 0 topic(s)
[OK] Create requested: mcp-list-test-<id>-a
[OK] Create requested: mcp-list-test-<id>-b
[OK] Both test topics listed with correct metadata
  mcp-list-test-<id>-a: partitions=1, replication=1
  mcp-list-test-<id>-b: partitions=3, replication=1
[OK] Pre-existing topics still listed
[OK] Test topics removed
PASS: kafka_list_topics (create, list, metadata, cleanup)
```

La propagación de metadatos y la eliminación se comprueban con reintentos y un presupuesto de 30 segundos por fase, más la latencia de las llamadas. Evita crear o eliminar otros topics durante la prueba. Si se interrumpe el script, falla la red o no se recibe la respuesta de creación, puede quedar algún topic temporal. Revisa los logs y elimina manualmente solo los nombres de prueba que correspondan a tu ejecución.

## 5. Prueba manual paso a paso

Si prefieres realizar cada operación manualmente, ejecuta:

```powershell
docker-compose cp scripts/manual_mcp.py kafka-mcp:/tmp/manual_mcp.py
docker-compose exec kafka-mcp python /tmp/manual_mcp.py
```

Cuando aparezca MCP>, escribe el nombre de la herramienta y pulsa Enter. Después introduce el JSON en una sola línea. No copies los prefijos MCP> ni JSON arguments.

### 5.1. Listar antes de crear

```text
MCP> kafka_list_topics
JSON arguments [{}]> {}
```

Ejemplo de respuesta:

```text
Topics in Kafka cluster:
• orders (partitions: 3, replication: 1)
```

Si no hay topics, la respuesta esperada es:

```text
No topics found in the Kafka cluster.
```

### 5.2. Crear dos topics de prueba

Elige nombres que no aparezcan en el listado inicial. Cambia los nombres de ejemplo si ya existen y utiliza los nuevos en los pasos siguientes.

```text
MCP> kafka_create_topic
JSON arguments [{}]> {"name":"mcp-list-manual-a","partitions":1,"replication_factor":1}
```

```text
MCP> kafka_create_topic
JSON arguments [{}]> {"name":"mcp-list-manual-b","partitions":3,"replication_factor":1}
```

Comprueba status success para ambos.

### 5.3. Volver a listar

```text
MCP> kafka_list_topics
JSON arguments [{}]> {}
```

Resultado esperado (junto a los topics que ya existían):

```text
• mcp-list-manual-a (partitions: 1, replication: 1)
• mcp-list-manual-b (partitions: 3, replication: 1)
```

Si no aparecen inmediatamente, repite el listado unos segundos después. Contrasta los nombres con el comando Kafka del paso 2, ejecutado en otra consola.

### 5.4. Consultar el detalle

```text
MCP> kafka_get_topic_info
JSON arguments [{}]> {"name":"mcp-list-manual-b"}
```

Comprueba partition_count = 3, replication_factor = 1 y tres entradas de partición.

### 5.5. Eliminar solo los topics creados para la prueba

```text
MCP> kafka_delete_topic
JSON arguments [{}]> {"name":"mcp-list-manual-a"}
Confirm topic deletion (yes/no): yes
```

```text
MCP> kafka_delete_topic
JSON arguments [{}]> {"name":"mcp-list-manual-b"}
Confirm topic deletion (yes/no): yes
```

Confirma únicamente si son los topics que has creado tú. No borres topics preexistentes.

### 5.6. Listado final

```text
MCP> kafka_list_topics
JSON arguments [{}]> {}
```

Los dos topics de prueba ya no deben aparecer, aunque la eliminación puede tardar unos instantes. Los topics anteriores deben seguir presentes. Escribe exit para cerrar el cliente.

## 6. Diagnóstico

```powershell
docker-compose ps
docker-compose logs --tail=100 kafka
docker-compose logs --tail=100 kafka-mcp
```

| Error | Qué revisar |
| --- | --- |
| Connection refused | Que kafka-mcp esté healthy y utilice el puerto 8888. |
| Not connected to Kafka | KAFKA_CONFIG_FILE y kafka.docker.properties; debe apuntar a kafka:29092. |
| Error listing topics | Logs de Kafka y MCP, y el listado directo del paso 2. |
| El listado está vacío | Puede ser correcto si aún no existen topics. Ejecuta la prueba completa para verificarlo. |
| Timeout o metadatos incorrectos | Estado del broker, creación/eliminación pendiente y logs. |
| SSL durante build | Sigue las instrucciones del README para tu entorno. No necesitas certificados para el MCP local. |
| El cliente no encuentra el script | Comprueba que hiciste git pull y docker-compose cp. |

## 7. Criterios de aceptación

- [ ] Kafka responde al listado directo.
- [ ] MCP inicializa correctamente la sesión.
- [ ] kafka_list_topics aparece entre las herramientas.
- [ ] La prueba de solo lectura devuelve PASS y código 0.
- [ ] Los dos topics temporales aparecen con sus particiones y réplicas correctas.
- [ ] Los topics preexistentes permanecen.
- [ ] Los topics temporales desaparecen tras la limpieza.
- [ ] La prueba completa devuelve PASS y código 0.

Los resultados de esta guía son esperados. La ejecución contra Docker debe realizarse en tu entorno. No es necesario reconstruir la imagen si los servicios ya están funcionando y solo vas a copiar los scripts.
