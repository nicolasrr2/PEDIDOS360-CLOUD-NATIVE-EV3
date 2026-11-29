package cl.duoc.dsy1107.pedidos360.metrics.service;

import static org.assertj.core.api.Assertions.assertThat;

import cl.duoc.dsy1107.pedidos360.metrics.dto.AnalyticsEvent;
import java.time.Instant;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.jdbc.JdbcTest;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.JdbcTemplate;

@JdbcTest
@Import(MetricsService.class)
class MetricsServiceTest {

    @Autowired
    private MetricsService metricsService;

    @Autowired
    private JdbcTemplate jdbcTemplate;

    @BeforeEach
    void clearStoredMetrics() {
        jdbcTemplate.update("DELETE FROM processed_analytics_events");
    }

    @Test
    void duplicateEventsDoNotIncrementMetricsTwice() {
        AnalyticsEvent event = new AnalyticsEvent(
                "analytics-1",
                "source-1",
                17L,
                "SOLICITUD_ANALYTICS",
                "APROBADA",
                "Vacaciones",
                4,
                Instant.parse("2026-11-29T12:00:00Z"),
                1
        );

        assertThat(metricsService.record(event)).isTrue();
        assertThat(metricsService.record(event)).isFalse();
        assertThat(metricsService.summary().totalEvents()).isEqualTo(1);
        assertThat(metricsService.summary().totalRequestedDays()).isEqualTo(4);
        assertThat(metricsService.summary().byStatus()).containsEntry("APROBADA", 1L);
    }
}
