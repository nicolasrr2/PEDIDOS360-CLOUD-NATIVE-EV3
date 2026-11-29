package cl.duoc.dsy1107.pedidos360.messaging.event;

import cl.duoc.dsy1107.pedidos360.entity.Solicitud;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import java.time.Instant;
import java.time.LocalDate;
import java.util.UUID;

public record SolicitudKafkaEvent(
        @NotBlank String eventId,
        @NotNull Long solicitudId,
        @NotBlank String eventType,
        @NotNull Instant occurredAt,
        @Min(1) int schemaVersion,
        @NotBlank String status,
        @NotBlank String requestType,
        @NotNull LocalDate fechaInicio,
        @NotNull LocalDate fechaFin
) {

    public static final String SOLICITUD_CREATED = "SOLICITUD_CREATED";
    public static final String SOLICITUD_APPROVED = "SOLICITUD_APPROVED";
    public static final String SOLICITUD_REJECTED = "SOLICITUD_REJECTED";
    public static final int CURRENT_SCHEMA_VERSION = 1;

    public static SolicitudKafkaEvent desde(Solicitud solicitud, String eventType) {
        return new SolicitudKafkaEvent(
                UUID.randomUUID().toString(),
                solicitud.getId(),
                eventType,
                Instant.now(),
                CURRENT_SCHEMA_VERSION,
                solicitud.getEstado().name(),
                solicitud.getTipo(),
                solicitud.getFechaInicio(),
                solicitud.getFechaFin()
        );
    }
}
