package cl.duoc.dsy1107.pedidos360.metrics.service;

import cl.duoc.dsy1107.pedidos360.metrics.dto.AnalyticsEvent;
import cl.duoc.dsy1107.pedidos360.metrics.dto.MetricsSummary;
import cl.duoc.dsy1107.pedidos360.metrics.dto.SolicitudMetric;
import java.sql.Timestamp;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class MetricsService {

    private final JdbcTemplate jdbcTemplate;

    public MetricsService(JdbcTemplate jdbcTemplate) {
        this.jdbcTemplate = jdbcTemplate;
    }

    @Transactional
    public boolean record(AnalyticsEvent event) {
        try {
            jdbcTemplate.update(
                    """
                    INSERT INTO processed_analytics_events
                        (event_id, source_event_id, solicitud_id, status, request_type,
                         solicitud_duration_days, occurred_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?)
                    """,
                    event.eventId(),
                    event.sourceEventId(),
                    event.solicitudId(),
                    event.status(),
                    event.requestType(),
                    event.solicitudDurationDays(),
                    Timestamp.from(event.occurredAt())
            );
            return true;
        }
        catch (DuplicateKeyException duplicate) {
            return false;
        }
    }

    @Transactional(readOnly = true)
    public MetricsSummary summary() {
        long total = jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM processed_analytics_events",
                Long.class
        );
        long totalDays = jdbcTemplate.queryForObject(
                "SELECT COALESCE(SUM(solicitud_duration_days), 0) FROM processed_analytics_events",
                Long.class
        );
        return new MetricsSummary(
                total,
                totalDays,
                groupedCounts("status"),
                groupedCounts("request_type")
        );
    }

    @Transactional(readOnly = true)
    public List<SolicitudMetric> byRequest(long solicitudId) {
        return jdbcTemplate.query(
                """
                SELECT event_id, source_event_id, solicitud_id, status, request_type,
                       solicitud_duration_days, processed_at
                FROM processed_analytics_events
                WHERE solicitud_id = ?
                ORDER BY processed_at, event_id
                """,
                (resultSet, rowNumber) -> new SolicitudMetric(
                        resultSet.getString("event_id"),
                        resultSet.getString("source_event_id"),
                        resultSet.getLong("solicitud_id"),
                        resultSet.getString("status"),
                        resultSet.getString("request_type"),
                        resultSet.getLong("solicitud_duration_days"),
                        resultSet.getTimestamp("processed_at").toInstant()
                ),
                solicitudId
        );
    }

    private Map<String, Long> groupedCounts(String column) {
        return jdbcTemplate.query(
                "SELECT " + column + ", COUNT(*) AS total FROM processed_analytics_events GROUP BY "
                        + column + " ORDER BY " + column,
                resultSet -> {
                    Map<String, Long> counts = new LinkedHashMap<>();
                    while (resultSet.next()) {
                        counts.put(resultSet.getString(1), resultSet.getLong("total"));
                    }
                    return counts;
                }
        );
    }
}
