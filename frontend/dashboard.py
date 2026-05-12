import json
import logging
import os
import time
from collections import deque
from datetime import datetime
from typing import Any

import pulsar
import streamlit as st


PULSAR_URL = os.getenv("PULSAR_URL", "pulsar://localhost:6650")
PROFILES = {
    "conservador": "#28a745",
    "moderado": "#007bff",
    "arrojado": "#dc3545",
}

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
logger = logging.getLogger("dashboard")


def create_consumers() -> tuple[pulsar.Client, dict[str, pulsar.Consumer]]:
    client = pulsar.Client(PULSAR_URL)
    consumers = {}
    for profile in PROFILES:
        topic = f"persistent://public/default/opportunities-{profile}"
        consumers[profile] = client.subscribe(
            topic,
            subscription_name=f"dashboard-{profile}",
            consumer_type=pulsar.ConsumerType.Shared,
        )
    return client, consumers


def format_time(ms: int) -> str:
    return datetime.fromtimestamp(ms / 1000).strftime("%H:%M:%S")


def opportunity_html(opportunity: dict[str, Any], color: str) -> str:
    detected_at = format_time(int(opportunity.get("detectedAt", 0) or 0))
    price = float(opportunity.get("triggerPrice", 0.0) or 0.0)
    volume = float(opportunity.get("triggerVolume", 0.0) or 0.0)
    return f"""
    <div style="border-left: 5px solid {color}; padding: 0.75rem; margin-bottom: 0.65rem;
                background: #ffffff; border-radius: 6px; box-shadow: 0 1px 4px rgba(0,0,0,0.08);">
        <div style="font-weight: 700; color: #222;">{opportunity.get("symbol", "-")} - {opportunity.get("patternType", "-")}</div>
        <div style="font-size: 0.92rem; color: #333;">$ {price:.2f} - volume {volume:.0f} - {detected_at}</div>
        <div style="font-size: 0.88rem; color: #555; margin-top: 0.35rem;">{opportunity.get("description", "-")}</div>
    </div>
    """


def drain_messages(consumers: dict[str, pulsar.Consumer], feeds: dict[str, deque], counters: dict[str, int]) -> None:
    for profile, consumer in consumers.items():
        while True:
            try:
                msg = consumer.receive(timeout_millis=100)
            except pulsar.Timeout:
                break
            try:
                opportunity = json.loads(msg.data().decode("utf-8"))
                feeds[profile].appendleft(opportunity)
                counters[profile] += 1
                consumer.acknowledge(msg)
            except Exception as exc:
                logger.exception("Erro ao processar mensagem do dashboard: %s", exc)
                consumer.negative_acknowledge(msg)


def render_dashboard(feeds: dict[str, deque], counters: dict[str, int]) -> None:
    st.title("Sistema de Oportunidades de Investimento - Apache Pulsar + Flink CEP")

    st.sidebar.header("Sistema")
    st.sidebar.write(f"PULSAR_URL: `{PULSAR_URL}`")
    st.sidebar.subheader("Topicos conectados")
    for profile in PROFILES:
        st.sidebar.write(f"`persistent://public/default/opportunities-{profile}`")
    st.sidebar.subheader("Mensagens")
    for profile, count in counters.items():
        st.sidebar.metric(profile.capitalize(), count)

    columns = st.columns(3)
    placeholders = {}
    for column, profile in zip(columns, PROFILES):
        with column:
            st.subheader(profile.capitalize())
            placeholders[profile] = st.empty()

    while True:
        drain_messages(st.session_state.consumers, feeds, counters)
        for profile, placeholder in placeholders.items():
            if feeds[profile]:
                html = "".join(opportunity_html(item, PROFILES[profile]) for item in list(feeds[profile])[:10])
            else:
                html = "<div style='color:#777;'>Aguardando oportunidades...</div>"
            placeholder.markdown(html, unsafe_allow_html=True)
        time.sleep(1)


def main() -> None:
    st.set_page_config(page_title="Investimentos CEP", layout="wide")

    if "feeds" not in st.session_state:
        st.session_state.feeds = {profile: deque(maxlen=10) for profile in PROFILES}
        st.session_state.counters = {profile: 0 for profile in PROFILES}
        st.session_state.client, st.session_state.consumers = create_consumers()

    render_dashboard(st.session_state.feeds, st.session_state.counters)


if __name__ == "__main__":
    main()
