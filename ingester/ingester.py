import json
import logging
import os
import time
from typing import Any

import pulsar
import websocket


PULSAR_URL = os.getenv("PULSAR_URL", "pulsar://localhost:6650")
FINNHUB_TOKEN = os.getenv("FINNHUB_TOKEN", "")
RAW_TOPIC = "persistent://public/default/raw-market-events"

SYMBOLS = ["AAPL", "MSFT", "NVDA", "GOOGL", "JPM", "GS", "XOM", "CVX", "AMZN", "TSLA"]

SYMBOL_TO_SECTOR = {
    "AAPL": "tecnologia",
    "MSFT": "tecnologia",
    "NVDA": "tecnologia",
    "GOOGL": "tecnologia",
    "AMZN": "tecnologia",
    "JPM": "financeiro",
    "GS": "financeiro",
    "XOM": "energia",
    "CVX": "energia",
    "TSLA": "consumo",
}

SECTOR_TO_PROFILE = {
    "tecnologia": "arrojado",
    "financeiro": "moderado",
    "energia": "conservador",
    "consumo": "arrojado",
}

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
logger = logging.getLogger("ingester")


def create_pulsar_producer() -> tuple[pulsar.Client, pulsar.Producer]:
    while True:
        try:
            client = pulsar.Client(PULSAR_URL)
            producer = client.create_producer(RAW_TOPIC, producer_name="finnhub-ingester")
            logger.info("Conectado ao Pulsar em %s", PULSAR_URL)
            return client, producer
        except Exception as exc:
            logger.exception("Falha ao conectar no Pulsar; nova tentativa em 5s: %s", exc)
            time.sleep(5)


class FinnhubIngester:
    def __init__(self) -> None:
        self.client: pulsar.Client | None = None
        self.producer: pulsar.Producer | None = None

    def ensure_producer(self) -> pulsar.Producer:
        if self.client is None or self.producer is None:
            self.client, self.producer = create_pulsar_producer()
        return self.producer

    def publish_trade(self, trade: dict[str, Any]) -> None:
        symbol = str(trade.get("s", ""))
        if symbol not in SYMBOL_TO_SECTOR:
            logger.debug("Ignorando simbolo nao monitorado: %s", symbol)
            return

        setor = SYMBOL_TO_SECTOR[symbol]
        perfil_alvo = SECTOR_TO_PROFILE[setor]
        event = {
            "symbol": symbol,
            "price": float(trade.get("p", 0.0)),
            "volume": float(trade.get("v", 0.0)),
            "timestamp": int(trade.get("t", int(time.time() * 1000))),
            "setor": setor,
            "perfil_alvo": perfil_alvo,
        }

        payload = json.dumps(event, ensure_ascii=False).encode("utf-8")
        properties = {"symbol": symbol, "setor": setor, "perfil_alvo": perfil_alvo}
        producer = self.ensure_producer()
        producer.send(payload, properties=properties, partition_key=symbol)
        logger.info(
            "Publicado trade symbol=%s setor=%s perfil=%s price=%.2f volume=%.2f timestamp=%s",
            symbol,
            setor,
            perfil_alvo,
            event["price"],
            event["volume"],
            event["timestamp"],
        )

    def on_message(self, ws: websocket.WebSocketApp, message: str) -> None:
        try:
            data = json.loads(message)
            if data.get("type") != "trade":
                logger.debug("Mensagem Finnhub ignorada: %s", data.get("type"))
                return
            for trade in data.get("data", []):
                try:
                    self.publish_trade(trade)
                except Exception as exc:
                    logger.exception("Erro ao publicar trade no Pulsar: %s", exc)
                    self.close_pulsar()
        except json.JSONDecodeError as exc:
            logger.warning("JSON invalido recebido da Finnhub: %s", exc)
        except Exception as exc:
            logger.exception("Erro inesperado ao processar mensagem Finnhub: %s", exc)

    def on_open(self, ws: websocket.WebSocketApp) -> None:
        logger.info("WebSocket Finnhub conectado; assinando simbolos: %s", ", ".join(SYMBOLS))
        for symbol in SYMBOLS:
            ws.send(json.dumps({"type": "subscribe", "symbol": symbol}))

    def on_error(self, ws: websocket.WebSocketApp, error: Exception) -> None:
        logger.error("Erro no WebSocket Finnhub: %s", error)

    def on_close(self, ws: websocket.WebSocketApp, status_code: int, message: str) -> None:
        logger.warning("WebSocket Finnhub fechado status=%s message=%s", status_code, message)

    def close_pulsar(self) -> None:
        if self.client is not None:
            try:
                self.client.close()
            except Exception:
                logger.debug("Erro ao fechar client Pulsar", exc_info=True)
        self.client = None
        self.producer = None

    def run(self) -> None:
        if not FINNHUB_TOKEN:
            logger.error("FINNHUB_TOKEN nao configurado. Configure .env antes de iniciar o ingester.")
        self.ensure_producer()

        while True:
            try:
                ws = websocket.WebSocketApp(
                    f"wss://ws.finnhub.io?token={FINNHUB_TOKEN}",
                    on_open=self.on_open,
                    on_message=self.on_message,
                    on_error=self.on_error,
                    on_close=self.on_close,
                )
                ws.run_forever(ping_interval=30, ping_timeout=10)
            except Exception as exc:
                logger.exception("Falha no loop WebSocket: %s", exc)
            logger.info("Reconectando ao WebSocket Finnhub em 5s...")
            time.sleep(5)


def main() -> None:
    FinnhubIngester().run()


if __name__ == "__main__":
    main()
