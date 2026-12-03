package cl.duoc.dsy1107.pedidos360.analytics.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import cl.duoc.dsy1107.pedidos360.analytics.dto.SolicitudEvent;
import cl.duoc.dsy1107.pedidos360.analytics.exception.InvalidKafkaEventException;
import jakarta.validation.Validation;
import jakarta.validation.ValidatorFactory;
import java.time.Instant;
import java.time.LocalDate;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;

class AnalyticsProcessorTest {

    private static final ValidatorFactory FACTORY = Validation.buildDefaultValidatorFactory();
    private final AnalyticsProcessor processor =
            new AnalyticsProcessor(FACTORY.getValidator());

    @AfterAll
    static void closeValidatorFactory() {
        FACTORY.close();
    }

    @Test
    void derivesDurationAndDeterministicEventId() {
        var first = processor.derive(event("source-1", "SOLICITUD_APPROVED"));
        var second = processor.derive(event("source-1", "SOLICITUD_APPROVED"));

        assertThat(first.solicitudDurationDays()).isEqualTo(4);
        assertThat(first.eventId()).isEqualTo(second.eventId());
        assertThat(first.sourceEventId()).isEqualTo("source-1");
    }

    @Test
    void rejectsUnknownEventTypes() {
        assertThatThrownBy(() -> processor.derive(event("source-2", "SOLICITUD_CHANGED")))
                .isInstanceOf(InvalidKafkaEventException.class)
                .hasMessageContaining("desconocido");
    }

    @Test
    void rejectsEventTypeAndStatusMismatch() {
        var mismatched = event("source-mismatch", "SOLICITUD_CREATED", "APROBADA");

        assertThatThrownBy(() -> processor.derive(mismatched))
                .isInstanceOf(InvalidKafkaEventException.class)
                .hasMessageContaining("incompatible");
    }

    @Test
    void tracksSuccessfullyPublishedSourceEvents() {
        assertThat(processor.alreadyPublished("source-3")).isFalse();
        processor.markPublished("source-3");
        assertThat(processor.alreadyPublished("source-3")).isTrue();
    }

    private SolicitudEvent event(String eventId, String eventType) {
        return event(eventId, eventType, "APROBADA");
    }

    private SolicitudEvent event(String eventId, String eventType, String status) {
        return new SolicitudEvent(
                eventId,
                7L,
                eventType,
                Instant.parse("2026-11-29T12:00:00Z"),
                1,
                status,
                "Vacaciones",
                LocalDate.parse("2026-12-01"),
                LocalDate.parse("2026-12-05")
        );
    }
}
