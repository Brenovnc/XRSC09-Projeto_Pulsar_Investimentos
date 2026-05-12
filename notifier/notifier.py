import json
import logging
import os
import time
from datetime import datetime
from typing import Any

import pulsar


PULSAR_URL = os.getenv("PULSAR_URL", "pulsar://localhost:6650")
PERFIL = os.getenv("PERFIL", "arrojado").lower()
VALID_PROFILES = {"conservador", "moderado", "arrojado"}

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
logger = logging.getLogger("notifier")


def connect_consumer() -> tuple[pulsar.Client, pulsar.Consumer]:
    if PERFIL not in VALID_PROFILES:
        raise ValueError(f"PERFIL invalido: {PERFIL}. Use conservador, moderado ou arrojado.")

    topic = f"persistent://public/default/opportunities-{PERFIL}"
    while True:
        try:
            client = pulsar.Client(PULSAR_URL)
            consumer = client.subscribe(
                topic,
                subscription_name=f"notifier-{PERFIL}",
                consumer_type=pulsar.ConsumerType.Shared,
            )
            logger.info("Notifier [%s] aguardando oportunidades...", PERFIL)
            return client, consumer
        except Exception as exc:
            logger.exception("Falha ao conectar no Pulsar; nova tentativa em 5s: %s", exc)
            time.sleep(5)


def format_alert(opportunity: dict[str, Any]) -> str:
    detected_ms = int(opportunity.get("detectedAt", 0) or 0)
    detected_at = datetime.fromtimestamp(detected_ms / 1000).strftime("%Y-%m-%d %H:%M:%S")
    price = float(opportunity.get("triggerPrice", 0.0) or 0.0)
    line = "=" * 60
    return (
        f"\n{line}\n"
        f"OPORTUNIDADE [{PERFIL.upper()}]\n"
        f"Ativo    : {opportunity.get('symbol', '-')}\n"
        f"Padrao   : {opportunity.get('patternType', '-')}\n"
        f"Preco    : $ {price:.2f}\n"
        f"Descricao: {opportunity.get('description', '-')}\n"
        f"Detectado: {detected_at}\n"
        f"{line}"
    )


def main() -> None:
    client, consumer = connect_consumer()
    try:
        while True:
            msg = consumer.receive()
            try:
                opportunity = json.loads(msg.data().decode("utf-8"))
                logger.info(format_alert(opportunity))
                consumer.acknowledge(msg)
            except Exception as exc:
                logger.exception("Erro ao processar oportunidade; solicitando redelivery: %s", exc)
                consumer.negative_acknowledge(msg)
    finally:
        client.close()


if __name__ == "__main__":
    main()
