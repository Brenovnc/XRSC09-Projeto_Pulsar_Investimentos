import json
import logging
import os
import time

import pulsar


PULSAR_URL = os.getenv("PULSAR_URL", "pulsar://localhost:6650")
NAIVE_TOPIC = "persistent://public/default/naive-opportunities"

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
logger = logging.getLogger("naive-client")


def connect() -> tuple[pulsar.Client, pulsar.Consumer]:
    while True:
        try:
            client = pulsar.Client(PULSAR_URL)
            consumer = client.subscribe(
                NAIVE_TOPIC,
                subscription_name="naive-client",
                consumer_type=pulsar.ConsumerType.Shared,
            )
            logger.info("Naive client conectado ao topico unico %s", NAIVE_TOPIC)
            return client, consumer
        except Exception as exc:
            logger.exception("Falha ao conectar no Pulsar; nova tentativa em 5s: %s", exc)
            time.sleep(5)


def main() -> None:
    client, consumer = connect()
    try:
        while True:
            msg = consumer.receive()
            try:
                opportunity = json.loads(msg.data().decode("utf-8"))
                # Este cliente recebe TODAS as oportunidades, independentemente do perfil.
                # Na arquitetura correta, cada perfil tem seu proprio topico Pulsar
                # e o cliente assina apenas o fluxo que faz sentido para ele.
                logger.info("Oportunidade naive recebida: %s", opportunity)
                consumer.acknowledge(msg)
            except Exception as exc:
                logger.exception("Erro no cliente naive; mensagem sera reenviada: %s", exc)
                consumer.negative_acknowledge(msg)
    finally:
        client.close()


if __name__ == "__main__":
    main()
