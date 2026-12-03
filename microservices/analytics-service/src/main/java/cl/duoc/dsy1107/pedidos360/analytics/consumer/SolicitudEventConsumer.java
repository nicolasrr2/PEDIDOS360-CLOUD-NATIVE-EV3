package cl.duoc.dsy1107.pedidos360.analytics.consumer;

import cl.duoc.dsy1107.pedidos360.analytics.dto.SolicitudEvent;
import cl.duoc.dsy1107.pedidos360.analytics.exception.RetryableKafkaProcessingException;
import cl.duoc.dsy1107.pedidos360.analytics.service.AnalyticsProcessor;
import cl.duoc.dsy1107.pedidos360.analytics.service.AnalyticsPublisher;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Component;

@Component
@ConditionalOnProperty(name = "app.kafka.enabled", havingValue = "true")
public class SolicitudEventConsumer {

    private static final Logger log = LoggerFactory.getLogger(SolicitudEventConsumer.class);

    private final AnalyticsProcessor processor;
    private final AnalyticsPublisher publisher;

    public SolicitudEventConsumer(AnalyticsProcessor processor, AnalyticsPublisher publisher) {
        this.processor = processor;
        this.publisher = publisher;
    }

    @KafkaListener(
            topics = "${pedidos360.kafka.topics.solicitudes-events}",
            groupId = "${spring.kafka.consumer.group-id}"
    )
    public void consume(
            SolicitudEvent event,
            @Header(KafkaHeaders.RECEIVED_TOPIC) String topic,
            @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
            @Header(KafkaHeaders.OFFSET) long offset
    ) {
        String eventId = event == null || event.eventId() == null
                ? "unavailable"
                : event.eventId();
        try {
            var analyticsEvent = processor.derive(event);
            eventId = analyticsEvent.sourceEventId();
            if (processor.alreadyPublished(eventId)) {
                log.info(
                        "Evento duplicado omitido: topic={}, partition={}, offset={}, eventId={}",
                        topic,
                        partition,
                        offset,
                        eventId
                );
                return;
            }

            publisher.publish(analyticsEvent);
            processor.markPublished(eventId);
            log.info(
                    "Evento analítico publicado: topic={}, partition={}, offset={}, eventId={}, solicitudId={}",
                    topic,
                    partition,
                    offset,
                    eventId,
                    event.solicitudId()
            );
        }
        catch (IllegalStateException ex) {
            throw new RetryableKafkaProcessingException(
                    "Fallo transitorio procesando eventId=" + eventId,
                    ex
            );
        }
    }
}
