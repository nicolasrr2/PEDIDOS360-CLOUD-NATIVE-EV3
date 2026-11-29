package cl.duoc.dsy1107.pedidos360.metrics.dto;

import java.time.Instant;

public record SolicitudMetric(
        String eventId,
        String sourceEventId,
        Long solicitudId,
        String status,
        String requestType,
        long solicitudDurationDays,
        Instant processedAt
) {
}
