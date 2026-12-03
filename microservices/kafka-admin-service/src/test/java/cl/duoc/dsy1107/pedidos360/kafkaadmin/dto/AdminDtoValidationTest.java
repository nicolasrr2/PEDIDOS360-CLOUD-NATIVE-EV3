package cl.duoc.dsy1107.pedidos360.kafkaadmin.dto;

import static org.assertj.core.api.Assertions.assertThat;

import jakarta.validation.Validation;
import jakarta.validation.ValidatorFactory;
import java.util.LinkedHashMap;
import java.util.Map;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;

class AdminDtoValidationTest {
    private static final ValidatorFactory FACTORY = Validation.buildDefaultValidatorFactory();

    @AfterAll
    static void closeValidatorFactory() {
        FACTORY.close();
    }

    @Test
    void topicRequestRejectsInvalidReplicationAndName() {
        var request = new TopicCreateRequest("bad name", 0, 4, null);
        var violations = FACTORY.getValidator().validate(request);
        assertThat(violations).isNotEmpty();
    }

    @Test
    void topicRequestRequiresPartitionAndReplicationValues() {
        var request = new TopicCreateRequest("valid-topic", null, null, null);

        assertThat(FACTORY.getValidator().validate(request))
                .extracting(violation -> violation.getPropertyPath().toString())
                .contains("partitions", "replicationFactor");
    }

    @Test
    void offsetRequestRejectsMissingAndIncompleteNestedMaps() {
        var validator = FACTORY.getValidator();
        assertThat(validator.validate(new OffsetRequest(null))).isNotEmpty();
        assertThat(validator.validate(new OffsetRequest(Map.of()))).isNotEmpty();

        var nullPartitions = new LinkedHashMap<String, Map<Integer, Long>>();
        nullPartitions.put("topic", null);
        assertThat(validator.validate(new OffsetRequest(nullPartitions))).isNotEmpty();

        var emptyPartitions = Map.of("topic", Map.<Integer, Long>of());
        assertThat(validator.validate(new OffsetRequest(emptyPartitions))).isNotEmpty();
    }

    @Test
    void offsetRequestRejectsBlankTopicsNullsAndNegativeValues() {
        var validator = FACTORY.getValidator();
        var invalidOffsets = new LinkedHashMap<String, Map<Integer, Long>>();
        invalidOffsets.put("", Map.of(0, 0L));
        invalidOffsets.put("topic-null-offset", new LinkedHashMap<>());
        invalidOffsets.get("topic-null-offset").put(0, null);
        invalidOffsets.put("topic-negative-partition", Map.of(-1, 0L));
        invalidOffsets.put("topic-negative-offset", Map.of(0, -1L));

        assertThat(validator.validate(new OffsetRequest(invalidOffsets))).isNotEmpty();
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
