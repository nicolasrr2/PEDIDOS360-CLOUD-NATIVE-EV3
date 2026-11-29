package cl.duoc.dsy1107.pedidos360.metrics.dto;

import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import java.time.Instant;

public record AnalyticsEvent(
        @NotBlank String eventId,
        @NotBlank String sourceEventId,
        @NotNull Long solicitudId,
        @NotBlank String eventType,
        @NotBlank String status,
        @NotBlank String requestType,
        @Min(0) long solicitudDurationDays,
        @NotNull Instant occurredAt,
        @Min(1) int schemaVersion
) {
}
