package cl.duoc.dsy1107.pedidos360.kafkaadmin.service;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;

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
    void blocksEssentialGroupDeletion() {
        assertThatThrownBy(() -> service.deleteGroup("pedidos360-analytics"))
                .isInstanceOf(ForbiddenException.class);
    }
}
