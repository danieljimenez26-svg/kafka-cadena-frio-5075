import json
import random
import time
from datetime import datetime, timezone
from kafka import KafkaProducer

BOOTSTRAP_SERVERS = "localhost:9092"
TOPIC_NAME = "telemetria-frio"
VEHICULOS = ["CAM-01", "CAM-02", "CAM-03", "CAM-04"]
TOTAL_EVENTOS = 65
UMBRAL_FRIO = -18.0


def crear_productor() -> KafkaProducer:
    return KafkaProducer(
        bootstrap_servers=BOOTSTRAP_SERVERS,
        acks="all",
        key_serializer=lambda k: k.encode("utf-8"),
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )


def main():
    producer = crear_productor()
    indices_anomalias = set(random.sample(range(TOTAL_EVENTOS), 8))
    anomalias_emitidas = 0

    print(f"Iniciando simulación de telemetría ({TOTAL_EVENTOS} eventos) hacia '{TOPIC_NAME}'...\n", flush=True)

    try:
        for i in range(TOTAL_EVENTOS):
            vehiculo = VEHICULOS[i % len(VEHICULOS)]
            es_anomalia = i in indices_anomalias

            if es_anomalia:
                temp_c = round(random.uniform(-17.5, -14.0), 2)
                anomalias_emitidas += 1
            else:
                temp_c = round(random.uniform(-22.0, -18.5), 2)

            lat = round(37.3891 + random.uniform(-0.05, 0.05), 4)
            lon = round(-5.9845 + random.uniform(-0.05, 0.05), 4)
            timestamp_iso = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

            evento = {
                "vehiculo": vehiculo,
                "temp_c": temp_c,
                "lat": lat,
                "lon": lon,
                "timestamp_iso": timestamp_iso,
            }

            future = producer.send(TOPIC_NAME, key=vehiculo, value=evento)
            record_metadata = future.get(timeout=10)

            etiqueta = " [ALERTA]" if es_anomalia else ""
            print(
                f"[{i+1:02d}/{TOTAL_EVENTOS}] Vehículo: {vehiculo} | "
                f"Temp: {temp_c:>6.2f}°C{etiqueta:<9} | "
                f"Partición: {record_metadata.partition} | "
                f"Offset: {record_metadata.offset}",
                flush=True
            )

            time.sleep(0.5)

    finally:
        producer.flush()
        producer.close()
        print("\n" + "=" * 60, flush=True)
        print("RESUMEN DE EMISIÓN:", flush=True)
        print(f"Total eventos enviados: {TOTAL_EVENTOS}", flush=True)
        print(f"Total anomalías emitidas (temp_c > {UMBRAL_FRIO}°C): {anomalias_emitidas}", flush=True)
        print("=" * 60, flush=True)


if __name__ == "__main__":
    main()