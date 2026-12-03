package cl.duoc.dsy1107.pedidos360.analytics.config;

import cl.duoc.dsy1107.pedidos360.analytics.exception.InvalidKafkaEventException;
import cl.duoc.dsy1107.pedidos360.analytics.dto.AnalyticsEvent;
import cl.duoc.dsy1107.pedidos360.analytics.dto.SolicitudEvent;
import java.util.LinkedHashMap;
import java.util.Map;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.Serializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.autoconfigure.kafka.KafkaProperties;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.kafka.listener.CommonErrorHandler;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.support.serializer.DelegatingByTypeSerializer;
import org.springframework.kafka.support.serializer.JsonSerializer;
import org.springframework.util.backoff.BackOff;
import org.springframework.util.backoff.BackOffExecution;

@Configuration
@EnableConfigurationProperties(KafkaMessagingProperties.class)
@ConditionalOnProperty(name = "app.kafka.enabled", havingValue = "true")
public class KafkaConfiguration {

    private static final Logger log = LoggerFactory.getLogger(KafkaConfiguration.class);

    @Bean
    public ProducerFactory<String, Object> kafkaProducerFactory(KafkaProperties properties) {
        Map<String, Object> producerProperties = new LinkedHashMap<>(
                properties.buildProducerProperties(null)
        );
        producerProperties.put(ProducerConfig.ACKS_CONFIG, "all");
        producerProperties.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        producerProperties.put(ProducerConfig.RETRIES_CONFIG, 5);
        producerProperties.put(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, 5);
        producerProperties.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 120000);

        JsonSerializer<Object> jsonSerializer = new JsonSerializer<>();
        Map<Class<?>, Serializer<?>> serializers = new LinkedHashMap<>();
        serializers.put(byte[].class, new ByteArraySerializer());
        serializers.put(SolicitudEvent.class, jsonSerializer);
        serializers.put(AnalyticsEvent.class, jsonSerializer);

        return new DefaultKafkaProducerFactory<>(
                producerProperties,
                new StringSerializer(),
                new DelegatingByTypeSerializer(serializers)
        );
    }

    @Bean
    public KafkaTemplate<String, Object> kafkaTemplate(
            ProducerFactory<String, Object> kafkaProducerFactory
    ) {
        return new KafkaTemplate<>(kafkaProducerFactory);
    }

    @Bean
    public CommonErrorHandler kafkaErrorHandler(
            KafkaTemplate<String, Object> kafkaTemplate,
            KafkaMessagingProperties properties
    ) {
        DeadLetterPublishingRecoverer deadLetterRecoverer =
                new DeadLetterPublishingRecoverer(
                        kafkaTemplate,
                        (record, exception) ->
                                new TopicPartition(record.topic() + ".DLT", record.partition())
                );
        deadLetterRecoverer.setFailIfSendResultIsError(true);

        DefaultErrorHandler errorHandler = new DefaultErrorHandler(
                (record, exception) -> {
                    Object value = record.value();
                    String eventId = value instanceof SolicitudEvent solicitudEvent
                            ? solicitudEvent.eventId()
                            : "unavailable";
                    log.error(
                            "Envío a DLT requerido: topic={}, partition={}, offset={}, eventId={}, causa={}",
                            record.topic(),
                            record.partition(),
                            record.offset(),
                            eventId,
                            exception.getMessage(),
                            exception
                    );
                    deadLetterRecoverer.accept(record, exception);
                },
                retryBackOff(properties.retry())
        );
        errorHandler.addNotRetryableExceptions(InvalidKafkaEventException.class);
        return errorHandler;
    }

    static BackOff retryBackOff(KafkaMessagingProperties.Retry retry) {
        long initialInterval = retry.initialInterval().toMillis();
        long maxInterval = retry.maxInterval().toMillis();
        int maxRetries = retry.maxRetries();
        double multiplier = retry.multiplier();
        if (initialInterval < 1 || maxInterval < initialInterval || maxRetries < 0
                || !Double.isFinite(multiplier) || multiplier < 1.0) {
            throw new IllegalArgumentException("La configuración de reintentos Kafka no es válida");
        }

        return () -> new BackOffExecution() {
            private int retries;
            private long nextInterval = initialInterval;

            @Override
            public long nextBackOff() {
                if (retries >= maxRetries) {
                    return STOP;
                }
                retries++;
                long interval = nextInterval;
                double scaledInterval = interval * multiplier;
                nextInterval = scaledInterval >= maxInterval
                        ? maxInterval
                        : Math.max(interval, (long) scaledInterval);
                return interval;
            }
        };
    }

}
