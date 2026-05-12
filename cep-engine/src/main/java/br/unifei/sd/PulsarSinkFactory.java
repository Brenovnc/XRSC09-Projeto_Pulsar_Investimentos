package br.unifei.sd;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.api.common.serialization.SerializationSchema;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.pulsar.sink.PulsarSink;

public final class PulsarSinkFactory {
    private PulsarSinkFactory() {
    }

    public static PulsarSink<Opportunity> createOpportunitySink(String pulsarUrl, String adminUrl, String topic) {
        return PulsarSink.<Opportunity>builder()
                .setServiceUrl(pulsarUrl)
                .setAdminUrl(adminUrl)
                .setTopics(topic)
                .setSerializationSchema(new OpportunitySerializationSchema())
                .setDeliveryGuarantee(DeliveryGuarantee.AT_LEAST_ONCE)
                .setProducerName("flink-cep-opportunity-producer")
                .build();
    }

    private static class OpportunitySerializationSchema implements SerializationSchema<Opportunity> {
        private static final long serialVersionUID = 1L;
        private transient ObjectMapper mapper;

        @Override
        public void open(InitializationContext context) {
            this.mapper = new ObjectMapper();
        }

        @Override
        public byte[] serialize(Opportunity opportunity) {
            try {
                if (mapper == null) {
                    mapper = new ObjectMapper();
                }
                return mapper.writeValueAsBytes(opportunity);
            } catch (Exception exc) {
                return "{\"serializationError\":true}".getBytes(java.nio.charset.StandardCharsets.UTF_8);
            }
        }
    }
}
