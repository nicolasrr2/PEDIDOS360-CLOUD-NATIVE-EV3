package cl.duoc.dsy1107.pedidos360.kafkaadmin.dto;

import static org.assertj.core.api.Assertions.assertThat;

import jakarta.validation.Validation;
import org.junit.jupiter.api.Test;

class AdminDtoValidationTest {
    @Test
    void topicRequestRejectsInvalidReplicationAndName() {
        var validator = Validation.buildDefaultValidatorFactory().getValidator();
        var request = new TopicCreateRequest("bad name", 0, 4, null);
        var violations = validator.validate(request);
        assertThat(violations).isNotEmpty();
    }

    @Test
    void configRequestMapsAllowedValues() {
        var request = new TopicConfigRequest(86400000L, "delete", 2);
        assertThat(request.toConfig())
                .containsEntry("retention.ms", "86400000")
                .containsEntry("cleanup.policy", "delete")
                .containsEntry("min.insync.replicas", "2");
    }
}
