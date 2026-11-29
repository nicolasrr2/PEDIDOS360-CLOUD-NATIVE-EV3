package cl.duoc.dsy1107.pedidos360.messaging.event;

import static org.assertj.core.api.Assertions.assertThat;

import cl.duoc.dsy1107.pedidos360.entity.EstadoSolicitud;
import cl.duoc.dsy1107.pedidos360.entity.Solicitud;
import java.time.LocalDate;
import org.junit.jupiter.api.Test;

class SolicitudKafkaEventTest {

    @Test
    void createsVersionedEventWithoutPersonalData() {
        Solicitud solicitud = new Solicitud();
        solicitud.setId(42L);
        solicitud.setTipo("Vacaciones");
        solicitud.setEstado(EstadoSolicitud.PENDIENTE);
        solicitud.setFechaInicio(LocalDate.parse("2026-12-01"));
        solicitud.setFechaFin(LocalDate.parse("2026-12-05"));
        solicitud.setCreadoPor("private-subject");
        solicitud.setCreadoPorEmail("private@example.com");
        solicitud.setMotivo("private reason");

        SolicitudKafkaEvent event =
                SolicitudKafkaEvent.desde(solicitud, SolicitudKafkaEvent.SOLICITUD_CREATED);

        assertThat(event.eventId()).isNotBlank();
        assertThat(event.solicitudId()).isEqualTo(42L);
        assertThat(event.eventType()).isEqualTo("SOLICITUD_CREATED");
        assertThat(event.schemaVersion()).isEqualTo(1);
        assertThat(event.status()).isEqualTo("PENDIENTE");
        assertThat(event.requestType()).isEqualTo("Vacaciones");
        assertThat(event.fechaInicio()).isEqualTo(LocalDate.parse("2026-12-01"));
        assertThat(event.fechaFin()).isEqualTo(LocalDate.parse("2026-12-05"));
        assertThat(SolicitudKafkaEvent.class.getRecordComponents())
                .extracting("name")
                .doesNotContain("creadoPor", "creadoPorEmail", "motivo", "comentarioAprobador");
    }
}
