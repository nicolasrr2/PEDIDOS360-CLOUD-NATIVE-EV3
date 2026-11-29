package cl.duoc.dsy1107.pedidos360.messaging.producer;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import cl.duoc.dsy1107.pedidos360.messaging.config.KafkaMessagingProperties;
import cl.duoc.dsy1107.pedidos360.messaging.event.SolicitudKafkaEvent;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;

class KafkaSolicitudEventPublisherTest {

    private KafkaTemplate<String, SolicitudKafkaEvent> kafkaTemplate;
    private KafkaSolicitudEventPublisher publisher;

    @SuppressWarnings("unchecked")
    @BeforeEach
    void setUp() {
        kafkaTemplate = org.mockito.Mockito.mock(KafkaTemplate.class);
        publisher = new KafkaSolicitudEventPublisher(
                kafkaTemplate,
                new KafkaMessagingProperties(
                        new KafkaMessagingProperties.Topics("pedidos360.solicitudes.events"),
                        Duration.ofSeconds(2)
                )
        );
    }

    @Test
    void waitsForKafkaConfirmationAndUsesRequestIdAsKey() {
        when(kafkaTemplate.send(anyString(), anyString(), any()))
                .thenReturn(CompletableFuture.completedFuture(null));

        publisher.publicar(event());

        verify(kafkaTemplate).send(
                "pedidos360.solicitudes.events",
                "19",
                event()
        );
    }

    @Test
    void reportsPublicationFailure() {
        CompletableFuture<SendResult<String, SolicitudKafkaEvent>> failed =
                new CompletableFuture<>();
        failed.completeExceptionally(new IllegalStateException("broker unavailable"));
        when(kafkaTemplate.send(anyString(), anyString(), any())).thenReturn(failed);

        assertThatThrownBy(() -> publisher.publicar(event()))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("No se pudo confirmar");
    }

    private SolicitudKafkaEvent event() {
        return new SolicitudKafkaEvent(
                "event-19",
                19L,
                SolicitudKafkaEvent.SOLICITUD_CREATED,
                Instant.parse("2026-11-29T12:00:00Z"),
                1,
                "PENDIENTE",
                "Vacaciones",
                LocalDate.parse("2026-12-01"),
                LocalDate.parse("2026-12-05")
        );
    }
}
