package cl.duoc.dsy1107.pedidos360.analytics.dto;

import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import java.time.Instant;
import java.time.LocalDate;

public record SolicitudEvent(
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
}
