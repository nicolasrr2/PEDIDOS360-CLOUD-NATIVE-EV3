package cl.duoc.dsy1107.pedidos360.analytics.service;

import cl.duoc.dsy1107.pedidos360.analytics.config.KafkaMessagingProperties;
import cl.duoc.dsy1107.pedidos360.analytics.dto.AnalyticsEvent;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Service;

@Service
@ConditionalOnProperty(name = "app.kafka.enabled", havingValue = "true")
public class AnalyticsPublisher {

    private final KafkaTemplate<String, Object> kafkaTemplate;
    private final KafkaMessagingProperties properties;

    public AnalyticsPublisher(
            KafkaTemplate<String, Object> kafkaTemplate,
            KafkaMessagingProperties properties
    ) {
        this.kafkaTemplate = kafkaTemplate;
        this.properties = properties;
    }

    public void publish(AnalyticsEvent event) {
        try {
            SendResult<String, Object> result = kafkaTemplate.send(
                            properties.topics().solicitudesAnalytics(),
                            event.solicitudId().toString(),
                            event
                    )
                    .get(properties.publishTimeout().toMillis(), TimeUnit.MILLISECONDS);
            if (result == null || result.getRecordMetadata() == null) {
                throw new IllegalStateException("Kafka no confirmó metadata de envío");
            }
        }
        catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Publicación analítica interrumpida", ex);
        }
        catch (ExecutionException | TimeoutException ex) {
            throw new IllegalStateException("No se confirmó la publicación analítica", ex);
        }
    }
}
