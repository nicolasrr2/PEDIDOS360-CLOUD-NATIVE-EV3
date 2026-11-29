package cl.duoc.dsy1107.pedidos360.metrics.consumer;

import cl.duoc.dsy1107.pedidos360.metrics.dto.AnalyticsEvent;
import cl.duoc.dsy1107.pedidos360.metrics.exception.InvalidKafkaEventException;
import cl.duoc.dsy1107.pedidos360.metrics.service.MetricsService;
import jakarta.validation.ConstraintViolation;
import jakarta.validation.Validator;
import java.util.Set;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Component;

@Component
@ConditionalOnProperty(name = "app.kafka.enabled", havingValue = "true")
public class AnalyticsEventConsumer {

    private static final Logger log = LoggerFactory.getLogger(AnalyticsEventConsumer.class);

    private final MetricsService metricsService;
    private final Validator validator;

    public AnalyticsEventConsumer(MetricsService metricsService, Validator validator) {
        this.metricsService = metricsService;
        this.validator = validator;
    }

    @KafkaListener(
            topics = "${pedidos360.kafka.topics.solicitudes-analytics}",
            groupId = "${spring.kafka.consumer.group-id}"
    )
    public void consume(
            AnalyticsEvent event,
            @Header(KafkaHeaders.RECEIVED_TOPIC) String topic,
            @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
            @Header(KafkaHeaders.OFFSET) long offset
    ) {
        String eventId = event == null ? "unavailable" : event.eventId();
        try {
            validate(event);
            boolean inserted = metricsService.record(event);
            if (inserted) {
                log.info(
                        "Métrica persistida: topic={}, partition={}, offset={}, eventId={}, solicitudId={}",
                        topic,
                        partition,
                        offset,
                        eventId,
                        event.solicitudId()
                );
            }
            else {
                log.info(
                        "Evento analítico duplicado omitido: topic={}, partition={}, offset={}, eventId={}",
                        topic,
                        partition,
                        offset,
                        eventId
                );
            }
        }
        catch (InvalidKafkaEventException ex) {
            throw ex;
        }
        catch (Exception ex) {
            log.error(
                    "Error al registrar métrica: topic={}, partition={}, offset={}, eventId={}, causa={}",
                    topic,
                    partition,
                    offset,
                    eventId,
                    ex.getMessage(),
                    ex
            );
            throw new IllegalStateException("Fallo transitorio guardando eventId=" + eventId, ex);
        }
    }

    private void validate(AnalyticsEvent event) {
        if (event == null) {
            throw new InvalidKafkaEventException("Evento analítico null");
        }
        Set<ConstraintViolation<AnalyticsEvent>> violations = validator.validate(event);
        if (!violations.isEmpty()) {
            throw new InvalidKafkaEventException(
                    "Payload analítico inválido: "
                            + violations.iterator().next().getPropertyPath()
            );
        }
        if (!"SOLICITUD_ANALYTICS".equals(event.eventType())) {
            throw new InvalidKafkaEventException(
                    "Tipo analítico desconocido: " + event.eventType()
            );
        }
        if (!Set.of("PENDIENTE", "APROBADA", "RECHAZADA").contains(event.status())) {
            throw new InvalidKafkaEventException(
                    "Estado de solicitud desconocido: " + event.status()
            );
        }
    }
}
