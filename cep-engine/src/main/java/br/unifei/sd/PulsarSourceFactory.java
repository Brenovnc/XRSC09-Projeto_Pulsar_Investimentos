package br.unifei.sd;

import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.connector.pulsar.source.PulsarSource;
import org.apache.flink.connector.pulsar.source.enumerator.cursor.StartCursor;

public final class PulsarSourceFactory {
    private PulsarSourceFactory() {
    }

    public static PulsarSource<String> createRawMarketSource(String pulsarUrl) {
        return PulsarSource.<String>builder()
                .setServiceUrl(pulsarUrl)
                .setStartCursor(StartCursor.latest())
                .setTopics("persistent://public/default/raw-market-events")
                .setDeserializationSchema(new SimpleStringSchema())
                .setSubscriptionName("flink-cep-engine")
                .setConsumerName("flink-cep-engine-consumer")
                .build();
    }
}
