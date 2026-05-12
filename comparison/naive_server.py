import json
import logging
import os
import time
from typing import Any

import pulsar


PULSAR_URL = os.getenv("PULSAR_URL", "pulsar://localhost:6650")
RAW_TOPIC = "persistent://public/default/raw-market-events"
NAIVE_TOPIC = "persistent://public/default/naive-opportunities"

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
logger = logging.getLogger("naive-server")


def connect() -> tuple[pulsar.Client, pulsar.Consumer, pulsar.Producer]:
    while True:
        try:
            client = pulsar.Client(PULSAR_URL)
            consumer = client.subscribe(
                RAW_TOPIC,
                subscription_name="naive-server",
                consumer_type=pulsar.ConsumerType.Shared,
            )
            producer = client.create_producer(NAIVE_TOPIC, producer_name="naive-server-producer")
            logger.info("Naive server conectado ao Pulsar em %s", PULSAR_URL)
            return client, consumer, producer
        except Exception as exc:
            logger.exception("Falha ao conectar no Pulsar; nova tentativa em 5s: %s", exc)
            time.sleep(5)


def classify_trade(trade: dict[str, Any], last_prices: dict[str, float]) -> dict[str, Any]:
    symbol = str(trade["symbol"])
    price = float(trade["price"])
    volume = float(trade["volume"])
    previous_price = last_prices.get(symbol)
    last_prices[symbol] = price

    # ABORDAGEM NAIVE / ANTI-PATTERN:
    # Este servidor centraliza regras de negocio, roteamento e estado em memoria.
    # Isso cria ponto unico de falha: se este processo cair, a distribuicao para.
    # Tambem cria acoplamento forte: alterar perfis ou regras exige deploy deste servidor.
    # No desenho correto, o estado temporal fica no Flink CEP e a distribuicao fica nos topicos Pulsar.
    if previous_price and price > previous_price * 1.02:
        perfil = "arrojado"
        pattern_type = "naive_price_change"
        description = "Servidor naive detectou variacao maior que 2% contra o ultimo preco local"
    elif volume > 10000:
        perfil = "moderado"
        pattern_type = "naive_high_volume"
        description = "Servidor naive detectou volume alto em uma unica mensagem"
    else:
        perfil = "conservador"
        pattern_type = "naive_default_route"
        description = "Servidor naive roteou por regra padrao quando nenhum criterio forte apareceu"

    # Outra fragilidade: o cliente final nao recebe um topico por perfil.
    # Todas as oportunidades saem misturadas em naive-opportunities, obrigando filtro na ponta.
    return {
        "symbol": symbol,
        "patternType": pattern_type,
        "perfilAlvo": perfil,
        "detectedAt": int(time.time() * 1000),
        "triggerPrice": price,
        "triggerVolume": volume,
        "description": description,
    }


def main() -> None:
    client, consumer, producer = connect()
    last_prices: dict[str, float] = {}

    try:
        while True:
            msg = consumer.receive()
            try:
                trade = json.loads(msg.data().decode("utf-8"))
                opportunity = classify_trade(trade, last_prices)
                producer.send(
                    json.dumps(opportunity, ensure_ascii=False).encode("utf-8"),
                    properties={
                        "symbol": opportunity["symbol"],
                        "perfil_alvo": opportunity["perfilAlvo"],
                    },
                )
                logger.info(
                    "Naive opportunity symbol=%s perfil=%s pattern=%s",
                    opportunity["symbol"],
                    opportunity["perfilAlvo"],
                    opportunity["patternType"],
                )
                consumer.acknowledge(msg)
            except Exception as exc:
                logger.exception("Erro no servidor naive; mensagem sera reenviada: %s", exc)
                consumer.negative_acknowledge(msg)
    finally:
        client.close()


if __name__ == "__main__":
    main()
