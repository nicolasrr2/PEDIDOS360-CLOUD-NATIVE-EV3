package cl.duoc.dsy1107.pedidos360.metrics.dto;

import java.util.Map;

public record MetricsSummary(
        long totalEvents,
        long totalRequestedDays,
        Map<String, Long> byStatus,
        Map<String, Long> byRequestType
) {
}
