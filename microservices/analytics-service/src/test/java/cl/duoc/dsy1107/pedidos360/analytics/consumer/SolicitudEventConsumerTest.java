package cl.duoc.dsy1107.pedidos360.analytics.consumer;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoInteractions;

import cl.duoc.dsy1107.pedidos360.analytics.dto.SolicitudEvent;
import cl.duoc.dsy1107.pedidos360.analytics.exception.InvalidKafkaEventException;
import cl.duoc.dsy1107.pedidos360.analytics.service.AnalyticsProcessor;
import cl.duoc.dsy1107.pedidos360.analytics.service.AnalyticsPublisher;
import jakarta.validation.Validation;
import jakarta.validation.ValidatorFactory;
import java.time.Instant;
import java.time.LocalDate;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;

class SolicitudEventConsumerTest {
    private static final ValidatorFactory FACTORY = Validation.buildDefaultValidatorFactory();

    @AfterAll
    static void closeValidatorFactory() {
        FACTORY.close();
    }

    @Test
    void validatesNullEventIdBeforeDeduplication() {
        var processor = new AnalyticsProcessor(FACTORY.getValidator());
        var publisher = mock(AnalyticsPublisher.class);
        var consumer = new SolicitudEventConsumer(processor, publisher);
        var event = new SolicitudEvent(
                null,
                7L,
                "SOLICITUD_CREATED",
                Instant.parse("2026-11-29T12:00:00Z"),
                1,
                "PENDIENTE",
                "EV3_TEST",
                LocalDate.parse("2026-12-01"),
                LocalDate.parse("2026-12-05")
        );

        assertThatThrownBy(() -> consumer.consume(event, "events", 0, 1))
                .isInstanceOf(InvalidKafkaEventException.class);
        verifyNoInteractions(publisher);
    }
}
