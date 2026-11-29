package cl.duoc.dsy1107.pedidos360.messaging.producer;

import cl.duoc.dsy1107.pedidos360.messaging.config.KafkaMessagingProperties;
import cl.duoc.dsy1107.pedidos360.messaging.event.SolicitudKafkaEvent;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;
import org.springframework.transaction.event.TransactionPhase;
import org.springframework.transaction.event.TransactionalEventListener;

@Component
@ConditionalOnProperty(name = "app.kafka.enabled", havingValue = "true")
public class KafkaSolicitudEventPublisher {

    private static final Logger log =
            LoggerFactory.getLogger(KafkaSolicitudEventPublisher.class);

    private final KafkaTemplate<String, SolicitudKafkaEvent> kafkaTemplate;
    private final KafkaMessagingProperties properties;

    public KafkaSolicitudEventPublisher(
            KafkaTemplate<String, SolicitudKafkaEvent> kafkaTemplate,
            KafkaMessagingProperties properties) {
        this.kafkaTemplate = kafkaTemplate;
        this.properties = properties;
    }

    @TransactionalEventListener(phase = TransactionPhase.AFTER_COMMIT)
    public void publicar(SolicitudKafkaEvent event) {
        try {
            kafkaTemplate.send(
                            properties.topics().solicitudesEvents(),
                            event.solicitudId().toString(),
                            event
                    )
                    .get(properties.publishTimeout().toMillis(), TimeUnit.MILLISECONDS);
            log.info(
                    "Evento Kafka confirmado: eventId={}, solicitudId={}, eventType={}, topic={}",
                    event.eventId(),
                    event.solicitudId(),
                    event.eventType(),
                    properties.topics().solicitudesEvents()
            );
        }
        catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(
                    "Publicación Kafka interrumpida para eventId=" + event.eventId(),
                    ex
            );
        }
        catch (ExecutionException | TimeoutException ex) {
            log.error(
                    "Falló la publicación Kafka: eventId={}, solicitudId={}, topic={}, causa={}",
                    event.eventId(),
                    event.solicitudId(),
                    properties.topics().solicitudesEvents(),
                    ex.getMessage(),
                    ex
            );
            throw new IllegalStateException(
                    "No se pudo confirmar la publicación Kafka para eventId=" + event.eventId(),
                    ex
            );
        }
    }
}
