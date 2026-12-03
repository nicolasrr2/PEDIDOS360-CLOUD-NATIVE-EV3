package cl.duoc.dsy1107.pedidos360.kafkaadmin.service;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoInteractions;

import cl.duoc.dsy1107.pedidos360.kafkaadmin.dto.TopicCreateRequest;
import cl.duoc.dsy1107.pedidos360.kafkaadmin.exception.AdminExceptions.ConflictException;
import cl.duoc.dsy1107.pedidos360.kafkaadmin.exception.AdminExceptions.ForbiddenException;
import java.util.Map;
import org.apache.kafka.clients.admin.Admin;
import org.junit.jupiter.api.Test;

class KafkaAdminServiceTest {
    private final KafkaAdminService service =
            new KafkaAdminService(mock(Admin.class), 5000);

    @Test
    void blocksEssentialTopicReplacement() {
        var request = new TopicCreateRequest(
                "pedidos360.solicitudes.events", 3, 3, Map.of());
        assertThatThrownBy(() -> service.createTopic(request))
                .isInstanceOf(ConflictException.class);
    }

    @Test
    void blocksNonTemporaryTopicDeletion() {
        assertThatThrownBy(() -> service.deleteTopic("pedidos360.solicitudes.events"))
                .isInstanceOf(ForbiddenException.class);
    }

    @Test
    void rejectsMinIsrGreaterThanReplicationFactorBeforeAdminCalls() {
        Admin admin = mock(Admin.class);
        var kafkaAdminService = new KafkaAdminService(admin, 5000);
        var request = new TopicCreateRequest(
                "ev3-admin-test-min-isr", 1, 1, Map.of("min.insync.replicas", "2"));

        assertThatThrownBy(() -> kafkaAdminService.createTopic(request))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("min ISR");
        verifyNoInteractions(admin);
    }

    @Test
    void rejectsNonNumericMinIsrBeforeAdminCalls() {
        Admin admin = mock(Admin.class);
        var kafkaAdminService = new KafkaAdminService(admin, 5000);
        var request = new TopicCreateRequest(
                "ev3-admin-test-min-isr", 1, 3, Map.of("min.insync.replicas", "invalid"));

        assertThatThrownBy(() -> kafkaAdminService.createTopic(request))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("entero");
        verifyNoInteractions(admin);
    }

    @Test
    void blocksEssentialTopicDeletionBeforeAdminCalls() {
        Admin admin = mock(Admin.class);
        var kafkaAdminService = new KafkaAdminService(admin, 5000);

        assertThatThrownBy(() -> kafkaAdminService.deleteTopic("pedidos360.solicitudes.events"))
                .isInstanceOf(ForbiddenException.class);
        verifyNoInteractions(admin);
    }

    @Test
    void blocksEssentialGroupDeletion() {
        assertThatThrownBy(() -> service.deleteGroup("pedidos360-analytics"))
                .isInstanceOf(ForbiddenException.class);
    }
}
