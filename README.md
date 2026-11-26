# Práctica AEE — De HDFS a Kafka para la telemetría de FríoSur

**Módulo:** 5075 – Sistemas de Big Data
**Ciclo:** Curso de Especialización en Inteligencia Artificial y Big Data
**Alumno:** *Daniel Jimenez Herrera*


---

## 1. De qué va esto (resumen rápido)

En la empresa de la práctica, cada camión mandaba un CSV diminuto cada minuto a HDFS. Eso
acabó reventando el NameNode y además las alertas de rotura de la cadena de frío llegaban horas tarde porque todo iba por procesos batch.

Lo que he montado aquí es un prototipo con **Kafka 4.0 en modo KRaft** (sin ZooKeeper) sobre
Docker que hace lo mismo pero en streaming:

- un **productor** en Python que simula 4 camiones y publica la telemetría en JSON,
- un **topic** con 3 particiones donde cada camión cae siempre en la misma partición (por eso
  va la clave `vehiculo`),
- un **consumidor** dentro de un *Consumer Group* que guarda las alertas (`temp_c > -18.0 °C`)
  en un log y confirma offsets a mano, así que como mínimo se procesa una vez.

---

## 2. Estructura del repositorio

```
kafka-cadena-frio-5074/
├── docker-compose.yml
├── requirements.txt
├── README.md
├── src/
│   ├── productor_frio.py
│   └── consumidor_alertas.py
└── evidencias/
    ├── E1_topic_describe.txt
    ├── E2_productor_salida.txt
    ├── E3A_group_antes_fallo.txt
    ├── E3B_group_despues_fallo.txt
    ├── alertas_detectadas.log
    └── IMG/                      (las mismas evidencias en captura)
        ├── E1_topic_describe.png
        ├── E2_productor_salida.png
        ├── E3A_group_antes_fallo.png
        ├── E3B_group_despues_fallo.png
        └── alertas_detectados_log.png
```

---


## 3. Cómo reproducirlo paso a paso

### 3.1. Entorno de Python

```bash
python3 -m venv .venv
source .venv/bin/activate        # en Windows: .venv\Scripts\activate
pip install -r requirements.txt
```

En `requirements.txt` solo hay una dependencia, `kafka-python-ng==2.2.3` (al buscar por internet he encontrado que `confluent-kafka` necesita descargar librdkafka, que al ser C da muchos más problemas que `kafka-python-ng==2.2.3` que es python puro, del mismo, las versiones más nuevas dan problemas   (2.2.6), así que he decidido por la 2.2.3).

### 3.2. Levantar Kafka

```bash
docker compose up -d
docker logs -f kafka-friosur
```

En los logs tiene que aparecer el broker arrancado y `Kafka Server started`. Como uso
KRaft, no hay contenedor de ZooKeeper: el propio nodo hace de broker y de controller
(`KAFKA_PROCESS_ROLES: broker,controller`).

Si quieres parar y empezar de cero (borrando los datos):

```bash
docker compose down -v
```

### 3.3. Crear el topic

```bash
docker exec -it kafka-friosur /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --create \
  --topic telemetria-frio \
  --partitions 3 \
  --replication-factor 1
```

Y para comprobar que ha quedado bien:

```bash
docker exec -it kafka-friosur /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --describe --topic telemetria-frio
```


### 3.4. Lanzar el productor

```bash
python src/productor_frio.py
```

Manda 65 eventos de los camiones `CAM-01` a `CAM-04`, con `acks="all"` y
el campo `vehiculo` como `key`. De vez en cuando mete una lectura por encima de -18 °C
(en esta ejecución han salido **8 anomalías**) y al final imprime el resumen. Le he añadido 
un flush = true en el código para obligarlo a pararse ya que por alguna razón me pasaba de 0 a 65
al cargar los eventos.

Cada línea de consola muestra vehículo, temperatura, **partición** y **offset**. Ahí se ve
el particionado determinista:

| Vehículo | Partición |
|----------|-----------|
| CAM-01   | 2         |
| CAM-02   | 1         |
| CAM-03   | 0         |
| CAM-04   | 1         |

`CAM-02` y `CAM-04` comparten la partición 1 porque el hash de la clave ha caído en el
mismo sitio, pero eso no rompe nada: dentro de una partición los mensajes van en orden, así
que el orden de cada camión se respeta igual.

### 3.5. Lanzar los consumidores (prueba de rebalanceo)

Terminal A y terminal B:

```bash
python src/consumidor_alertas.py
```

Tercera terminal, para ver el reparto del grupo:

```bash
docker exec -it kafka-friosur /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 \
  --describe --group grupo-alertas-frio
```

Antes de mandar nada, el grupo se reparte las 3 particiones entre los dos consumidores
(E3-A): un `CONSUMER-ID` se queda con 0 y 1 y el otro con la 2.

Luego, con el productor en marcha (terminal C), sobre la mitad de la emisión corto uno de
los consumidores con `Ctrl + C` y vuelvo a mirar el grupo al terminar (E3-B). El consumidor
que sobrevive se queda con las **3 particiones** y el `LAG` final es **0** en las tres:

| Partición | CURRENT-OFFSET | LOG-END-OFFSET | LAG |
|-----------|----------------|----------------|-----|
| 0         | 37             | 37             | 0   |
| 1         | 74             | 74             | 0   |
| 2         | 40             | 40             | 0   |


### 3.6. Comprobar las alertas

El consumidor escribe una línea por alerta en `evidencias/alertas_detectadas.log` (en modo
*append*, con `flush()`) **antes** de hacer `consumer.commit()`. Al final del archivo hay
**8 líneas**, que coinciden con las 8 anomalías que dijo el productor. Esa es la E4.

---

## 4. Evidencias y qué demuestra cada una

| Evidencia | Fichero | Qué se ve |
|-----------|---------|-----------|
| E1 | `E1_topic_describe.txt` | Topic `telemetria-frio`, 3 particiones, RF 1, líder 1 |
| E2 | `E2_productor_salida.txt` | 65 eventos, partición fija por camión, resumen con 8 anomalías |
| E3-A | `E3A_group_antes_fallo.txt` | Reparto 2 + 1 entre los dos consumidores |
| E3-B | `E3B_group_despues_fallo.txt` | Un solo consumidor con las 3 particiones y LAG 0 |
| E4 | `alertas_detectadas.log` | 8 alertas, con partición y offset, = 8 anomalías emitidas |

En `evidencias/IMG/` están las capturas de pantalla de las mismas ejecuciones, para añadir ambas comprobaciones.

---

## 5. Análisis arquitectónico (Fase 4)

### 5.1. ¿Por qué esto arregla el Small Files Problem de HDFS?

El problema está en que el NameNode guarda en memoria el espacio de nombres y el mapa de bloques [2], así que miles de CSV diminutos (uno por camión y minuto) le llenan la RAM de metadatos, y encima HDFS no está pensado para leer ficheros de pocos KB [2].

Kafka no guarda un fichero por evento: un topic es un log particionado donde los mensajes se añaden al final y se leen por offset [5]. Lo que ocupa son los segments, que se cierran por tamaño o por tiempo según la retención [1], así que da igual 60 mensajes que 60 millones. Y si luego hay que dejar los datos en HDFS, con Spark Structured Streaming se escribe Parquet grande por micro-batch [4], que es lo que arregla el lado del almacenamiento.

### 5.2. ¿Qué pasa si quito la `key`? ¿Y con una 4.ª instancia?

Sin key Kafka reparte por round-robin/sticky [1], así que las lecturas de un camión caen en particiones distintas y las procesa consumidores distintos [1]: se pierde el orden por camión, y en una cadena de frío eso son alertas que saltan tarde. Con key se hace hash(key) % nºParticiones [1] y cada camión cae siempre en la misma partición; como una partición solo la lee un consumidor del grupo y dentro va en orden de offset [1][5], el orden queda garantizado. En mi reparto se ve: CAM-02 y CAM-04 comparten la 1 por casualidad del hash, y no pasa nada.

Con 3 particiones y una 4.ª instancia, el coordinador reparte como mucho una partición por consumidor [1], así que el cuarto se queda idle. Solo sirve de recambio si cae otro; para que aporte habría que crear el topic con más particiones (yo pondría 6), y mejor decidirlo antes, porque al añadirlas cambia el hash de las claves que ya hay [1].

### 5.3. Puente hacia Spark: los `KAFKA_ADVERTISED_LISTENERS`

Ahora solo hay un listener, el que se anuncia como localhost:9092. A mí me vale, pero a un contenedor de Spark no: al conectarse, Kafka le devuelve la dirección anunciada y el cliente se reconecta ahí [1], así que desde dentro de la red localhost es el propio contenedor de Spark y falla. Se arregla con dos listeners, uno para fuera y otro que se anuncia como kafka:29092 para la red Docker [1]. Spark usaría ese en kafka.bootstrap.servers [4], y el controller de KRaft se queda aparte porque es tráfico interno [3].

KAFKA_LISTENERS: PLAINTEXT://:9092,CONTROLLER://:9093,PLAINTEXT_INTERNAL://:29092
KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://localhost:9092,PLAINTEXT_INTERNAL://kafka:29092
KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT,PLAINTEXT_INTERNAL:PLAINTEXT
KAFKA_INTER_BROKER_LISTENER_NAME: PLAINTEXT_INTERNAL

El 29092 no se publica en ports, que solo se usa entre contenedores.

---

## 6. Problemas con los que me he peleado

- El consumidor no veía nada porque en la primera prueba se había quedado un grupo con
  offsets ya confirmados. Con `auto_offset_reset="earliest"` y un topic limpio se arregló.
- En `E3-A` me aparecían 20 líneas en lugar de 8 ya que me conservaba alertas de las pruebas
  anteriores. Con el comando `(Get-Content evidencias\alertas_detectadas.log -Encoding UTF8 | Select-Object -Last 8) | Set-Content evidencias\alertas_detectadas.log -Encoding UTF8` filtro solo las últimas 8 alertas(las necesarias)
- Los offsets de `E3-B` no empiezan en 0 por los mensajes de las pruebas previas; el `LAG` a
  0 es lo que demuestra que se ha consumido todo.

---

## 7. Referencias (IEEE)

[1] Apache Software Foundation, "Apache Kafka Documentation", *Apache Kafka*. [En línea].
Disponible en: https://kafka.apache.org/documentation/

[2] Apache Software Foundation, "HDFS Architecture Guide", *Apache Hadoop Documentation*.
[En línea]. Disponible en:
https://hadoop.apache.org/docs/stable/hadoop-project-dist/hadoop-hdfs/HdfsDesign.html

[3] Apache Software Foundation, "Apache Kafka 4.0 Documentation — KRaft". [En línea].
Disponible en: https://kafka.apache.org/documentation/#kraft

[4] Apache Software Foundation, "Structured Streaming + Kafka Integration Guide", *Apache
Spark Documentation*. [En línea]. Disponible en:
https://spark.apache.org/docs/latest/structured-streaming-kafka-integration.html

[5] J. Kreps, N. Narkhede y J. Rao, "Kafka: a Distributed Messaging System for Log
Processing", en *Proc. NetDB*, 2011. [En línea]. Disponible en:
https://www.microsoft.com/en-us/research/wp-content/uploads/2017/09/Kafka.pdf
