import json # Importaciones 
import time
import logging
from datetime import datetime, timezone

import boto3
from botocore.exceptions import ClientError
from kafka import KafkaConsumer

# Configuraciones Kafka y Timestream
BOOTSTRAP_SERVERS = "51.49.235.244:9092"
KAFKA_USERNAME     = "kafka_client"
KAFKA_PASSWORD     = "88b8a35dca1a04da57dc5f3e"
TOPIC_IN           = "imat3b-LINK"
GROUP_ID           = "imat3b12"

REGION         = "eu-west-1"
DATABASE       = "imat3a_crypto_rt"
TABLE          = "imat3b-LINK"

# Configuración de logging
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s"
)
log = logging.getLogger(__name__)


def iso_to_epoch_ms(iso_str: str) -> str: # Con esta función se convierte timestamp ISO a epochs en milisegundos
    dt = datetime.fromisoformat(iso_str.replace("Z", "+00:00"))
    return str(int(dt.timestamp() * 1000))


def build_record(msg: dict) -> dict: # Esta función construye el registro Timestream a partir del mensaje Kafka
    # El mensaje contendrá: timestamp, symbol, close y volume
    symbol      = msg["symbol"]
    timestamp   = msg["@timestamp"]
    close       = float(msg["close"])
    volume      = float(msg["volume"])

    epoch_ms = iso_to_epoch_ms(timestamp) # Convertimos a epochs

    return { # Construimos el registro en formato Timestream con las dimensiones y medidas correspondientes
        "Dimensions": [
            {"Name": "symbol",       "Value": symbol},
            {"Name": "source_topic", "Value": TOPIC_IN},
            {"Name": "event_ts",     "Value": timestamp},
        ],
        "MeasureName":      "close", # Almacenaremos el precio de cierre
        "MeasureValue":     str(close),
        "MeasureValueType": "DOUBLE",
        "Time":             epoch_ms,
        "TimeUnit":         "MILLISECONDS",
        "Version":          int(time.time() * 1000),
    }


def write_to_timestream(client, record: dict) -> None: # Con esta función escribimos el registro en Timestream y manejamos posibles errores
    try:
        client.write_records( # Escribimos el registro en Timestream
            DatabaseName=DATABASE,
            TableName=TABLE,
            Records=[record],
        )
        log.info( # Logueamos el resultado si funciona
            "✅ Timestream OK | symbol=%s | close=%s | ts=%s",
            record["Dimensions"][0]["Value"],
            record["MeasureValue"],
            record["Dimensions"][2]["Value"],
        )
    except ClientError as exc: # Aquí manejas los posibles errores que puedan darse (como de rechazo de registros o de conexión)
        code = exc.response["Error"]["Code"]
        if code == "RejectedRecordsException":
            rejected = exc.response.get("RejectedRecords", [])
            log.warning("Registros rechazados: %s", rejected)
        else:
            log.error("Error Timestream: %s", exc)
            raise

def main() -> None: # Función principal 
    log.info("Iniciando consumer HU-8 (quotes) …")
    log.info("Topic Kafka : %s", TOPIC_IN)
    log.info("Timestream  : %s / %s @ %s", DATABASE, TABLE, REGION)

    # Cliente Timestream
    ts_client = boto3.client("timestream-write", region_name=REGION) # Creamos el cliente de Timestream

    # Consumer Kafka
    consumer = KafkaConsumer( # Configuramos el consumer de Kafka con las credenciales y parámetros necesarios para consumir los mensajes
        TOPIC_IN,
        bootstrap_servers=BOOTSTRAP_SERVERS,
        security_protocol="SASL_PLAINTEXT",
        sasl_mechanism="PLAIN",
        sasl_plain_username=KAFKA_USERNAME,
        sasl_plain_password=KAFKA_PASSWORD,
        group_id=GROUP_ID,
        auto_offset_reset="latest",
        enable_auto_commit=True,
        key_deserializer=lambda v: v.decode("utf-8") if v else None,
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
    )

    log.info("Consumer conectado. Esperando mensajes…  (Ctrl+C para salir)")

    try:
        for kafka_record in consumer: # Iteramos sobre los mensajes que llegan del topic Kafka
            try:
                msg = kafka_record.value # Obtenemos el valor del mensaje
                log.debug("Mensaje recibido: %s", msg)

                record = build_record(msg) # Construimos el registro Timestream a partir del mensaje Kafka
                write_to_timestream(ts_client, record) # Escribimos el registro en Timestream

            except (KeyError, ValueError) as exc: # Manejo de errores
                log.warning("Mensaje malformado, se descarta: %s | Error: %s", kafka_record.value, exc)
            except Exception as exc:
                log.error("Error inesperado procesando mensaje: %s", exc)

    except KeyboardInterrupt: # Permite salir del bucle con Ctrl + C
        log.info("Interrumpido por el usuario.")
    finally:
        consumer.close()
        log.info("Consumer cerrado.")


if __name__ == "__main__":
    main()
