package br.unifei.sd;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.cep.CEP;
import org.apache.flink.cep.PatternSelectFunction;
import org.apache.flink.cep.PatternStream;
import org.apache.flink.cep.pattern.Pattern;
import org.apache.flink.cep.pattern.conditions.IterativeCondition;
import org.apache.flink.cep.pattern.conditions.SimpleCondition;
import org.apache.flink.connector.pulsar.source.PulsarSource;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.KeyedStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.windowing.time.Time;
import org.apache.flink.util.Collector;

public class CEPEngine {
    private static final String DEFAULT_PULSAR_URL = "pulsar://pulsar-broker:6650";
    private static final String DEFAULT_PULSAR_ADMIN_URL = "http://pulsar-broker:8080";

    public static void main(String[] args) throws Exception {
        String pulsarUrl = System.getenv().getOrDefault("PULSAR_URL", DEFAULT_PULSAR_URL);
        String pulsarAdminUrl = System.getenv().getOrDefault("PULSAR_ADMIN_URL", DEFAULT_PULSAR_ADMIN_URL);

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.enableCheckpointing(10000L);

        PulsarSource<String> source = PulsarSourceFactory.createRawMarketSource(pulsarUrl);
        DataStream<TradeEvent> tradeStream = env
                .fromSource(source, WatermarkStrategy.noWatermarks(), "Pulsar raw-market-events")
                .flatMap(new TradeEventDeserializer())
                .assignTimestampsAndWatermarks(
                        WatermarkStrategy
                                .<TradeEvent>forBoundedOutOfOrderness(Duration.ofSeconds(5))
                                .withTimestampAssigner((event, timestamp) -> event.getTimestamp()));

        KeyedStream<TradeEvent, String> keyedBySymbol = tradeStream.keyBy(TradeEvent::getSymbol);

        DataStream<Opportunity> breakout = detectPriceBreakout(keyedBySymbol);
        DataStream<Opportunity> highVolume = detectHighVolume(keyedBySymbol);
        DataStream<Opportunity> stablePrice = detectStablePrice(keyedBySymbol);

        DataStream<Opportunity> opportunities = breakout.union(highVolume, stablePrice);

        opportunities
                .filter(opp -> "conservador".equals(opp.getPerfilAlvo()))
                .sinkTo(PulsarSinkFactory.createOpportunitySink(
                        pulsarUrl,
                        pulsarAdminUrl,
                        "persistent://public/default/opportunities-conservador"))
                .name("Pulsar sink conservador");

        opportunities
                .filter(opp -> "moderado".equals(opp.getPerfilAlvo()))
                .sinkTo(PulsarSinkFactory.createOpportunitySink(
                        pulsarUrl,
                        pulsarAdminUrl,
                        "persistent://public/default/opportunities-moderado"))
                .name("Pulsar sink moderado");

        opportunities
                .filter(opp -> "arrojado".equals(opp.getPerfilAlvo()))
                .sinkTo(PulsarSinkFactory.createOpportunitySink(
                        pulsarUrl,
                        pulsarAdminUrl,
                        "persistent://public/default/opportunities-arrojado"))
                .name("Pulsar sink arrojado");

        env.execute("InvestmentCEPEngine");
    }

    private static DataStream<Opportunity> detectPriceBreakout(KeyedStream<TradeEvent, String> stream) {
        Pattern<TradeEvent, ?> pattern = Pattern
                .<TradeEvent>begin("start")
                .next("end")
                .where(new IterativeCondition<TradeEvent>() {
                    @Override
                    public boolean filter(TradeEvent end, Context<TradeEvent> context) throws Exception {
                        for (TradeEvent start : context.getEventsForPattern("start")) {
                            return end.getPrice() > start.getPrice() * 1.02;
                        }
                        return false;
                    }
                })
                .within(Time.minutes(5));

        PatternStream<TradeEvent> patternStream = CEP.pattern(stream, pattern);
        return patternStream.select(new PatternSelectFunction<TradeEvent, Opportunity>() {
            @Override
            public Opportunity select(Map<String, List<TradeEvent>> match) {
                TradeEvent end = match.get("end").get(0);
                return new Opportunity(
                        end.getSymbol(),
                        "price_breakout",
                        "arrojado",
                        System.currentTimeMillis(),
                        end.getPrice(),
                        end.getVolume(),
                        "Ativo " + end.getSymbol() + " valorizou mais de 2% em menos de 5 minutos");
            }
        });
    }

    private static DataStream<Opportunity> detectHighVolume(KeyedStream<TradeEvent, String> stream) {
        Pattern<TradeEvent, ?> pattern = Pattern
                .<TradeEvent>begin("spike")
                .where(new SimpleCondition<TradeEvent>() {
                    @Override
                    public boolean filter(TradeEvent event) {
                        return event.getVolume() > 10000.0;
                    }
                })
                .next("confirm")
                .where(new SimpleCondition<TradeEvent>() {
                    @Override
                    public boolean filter(TradeEvent event) {
                        return event.getVolume() > 10000.0;
                    }
                })
                .within(Time.minutes(3));

        PatternStream<TradeEvent> patternStream = CEP.pattern(stream, pattern);
        return patternStream.select(new PatternSelectFunction<TradeEvent, Opportunity>() {
            @Override
            public Opportunity select(Map<String, List<TradeEvent>> match) {
                TradeEvent confirm = match.get("confirm").get(0);
                return new Opportunity(
                        confirm.getSymbol(),
                        "high_volume",
                        "moderado",
                        System.currentTimeMillis(),
                        confirm.getPrice(),
                        confirm.getVolume(),
                        "Volume elevado sustentado detectado em " + confirm.getSymbol());
            }
        });
    }

    private static DataStream<Opportunity> detectStablePrice(KeyedStream<TradeEvent, String> stream) {
        Pattern<TradeEvent, ?> pattern = Pattern
                .<TradeEvent>begin("e1")
                .next("e2")
                .where(new IterativeCondition<TradeEvent>() {
                    @Override
                    public boolean filter(TradeEvent e2, Context<TradeEvent> context) throws Exception {
                        for (TradeEvent e1 : context.getEventsForPattern("e1")) {
                            return relativeDiff(e1.getPrice(), e2.getPrice()) < 0.005;
                        }
                        return false;
                    }
                })
                .next("e3")
                .where(new IterativeCondition<TradeEvent>() {
                    @Override
                    public boolean filter(TradeEvent e3, Context<TradeEvent> context) throws Exception {
                        for (TradeEvent e2 : context.getEventsForPattern("e2")) {
                            return relativeDiff(e2.getPrice(), e3.getPrice()) < 0.005;
                        }
                        return false;
                    }
                })
                .within(Time.minutes(10));

        PatternStream<TradeEvent> patternStream = CEP.pattern(stream, pattern);
        return patternStream.select(new PatternSelectFunction<TradeEvent, Opportunity>() {
            @Override
            public Opportunity select(Map<String, List<TradeEvent>> match) {
                TradeEvent e3 = match.get("e3").get(0);
                return new Opportunity(
                        e3.getSymbol(),
                        "stable_price",
                        "conservador",
                        System.currentTimeMillis(),
                        e3.getPrice(),
                        e3.getVolume(),
                        "Ativo " + e3.getSymbol() + " demonstra estabilidade de preco nos ultimos 10 minutos");
            }
        });
    }

    private static double relativeDiff(double a, double b) {
        double denominator = Math.max(Math.abs(a), 0.000001);
        return Math.abs(a - b) / denominator;
    }

    private static class TradeEventDeserializer implements FlatMapFunction<String, TradeEvent> {
        private static final long serialVersionUID = 1L;
        private transient ObjectMapper mapper;

        @Override
        public void flatMap(String value, Collector<TradeEvent> out) {
            try {
                if (mapper == null) {
                    mapper = new ObjectMapper()
                            .configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false);
                }
                TradeEvent event = mapper.readValue(value, TradeEvent.class);
                if (event.getSymbol() != null && event.getTimestamp() > 0L) {
                    out.collect(event);
                }
            } catch (Exception ignored) {
                // Mensagens invalidas nao derrubam o job; elas sao descartadas e o fluxo continua.
            }
        }
    }
}
