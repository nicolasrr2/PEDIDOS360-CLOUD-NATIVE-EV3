package cl.duoc.dsy1107.pedidos360.analytics.service;

import cl.duoc.dsy1107.pedidos360.analytics.dto.AnalyticsEvent;
import cl.duoc.dsy1107.pedidos360.analytics.dto.SolicitudEvent;
import cl.duoc.dsy1107.pedidos360.analytics.exception.InvalidKafkaEventException;
import jakarta.validation.ConstraintViolation;
import jakarta.validation.Validator;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import org.springframework.stereotype.Service;

@Service
public class AnalyticsProcessor {

    private static final Set<String> EVENT_TYPES = Set.of(
            "SOLICITUD_CREATED",
            "SOLICITUD_APPROVED",
            "SOLICITUD_REJECTED"
    );
    private static final Set<String> STATUSES = Set.of(
            "PENDIENTE",
            "APROBADA",
            "RECHAZADA"
    );

    private final Validator validator;
    private final Set<String> publishedSourceEventIds = ConcurrentHashMap.newKeySet();

    public AnalyticsProcessor(Validator validator) {
        this.validator = validator;
    }

    public AnalyticsEvent derive(SolicitudEvent event) {
        if (event == null) {
            throw new InvalidKafkaEventException("El evento de solicitud es null");
        }

        Set<ConstraintViolation<SolicitudEvent>> violations = validator.validate(event);
        if (!violations.isEmpty()) {
            throw new InvalidKafkaEventException(
                    "Payload inválido: " + violations.iterator().next().getPropertyPath()
            );
        }
        if (!EVENT_TYPES.contains(event.eventType())) {
            throw new InvalidKafkaEventException(
                    "Tipo de evento desconocido: " + event.eventType()
            );
        }
        if (!STATUSES.contains(event.status())) {
            throw new InvalidKafkaEventException(
                    "Estado de solicitud desconocido: " + event.status()
            );
        }
        if (event.fechaFin().isBefore(event.fechaInicio())) {
            throw new InvalidKafkaEventException("fechaFin es anterior a fechaInicio");
        }

        long durationDays = ChronoUnit.DAYS.between(event.fechaInicio(), event.fechaFin());
        String analyticsEventId = UUID.nameUUIDFromBytes(
                ("pedidos360.analytics:" + event.eventId()).getBytes(StandardCharsets.UTF_8)
        ).toString();

        return new AnalyticsEvent(
                analyticsEventId,
                event.eventId(),
                event.solicitudId(),
                "SOLICITUD_ANALYTICS",
                event.status(),
                event.requestType(),
                durationDays,
                Instant.now(),
                AnalyticsEvent.CURRENT_SCHEMA_VERSION
        );
    }

    public boolean alreadyPublished(String sourceEventId) {
        return publishedSourceEventIds.contains(sourceEventId);
    }

    public void markPublished(String sourceEventId) {
        publishedSourceEventIds.add(sourceEventId);
    }
}
