package cl.duoc.dsy1107.pedidos360.kafkaadmin.dto;

import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.Pattern;
import java.util.Map;

public record TopicConfigRequest(
        @Min(60000) Long retentionMs,
        @Pattern(regexp = "delete|compact", message = "cleanupPolicy debe ser delete o compact") String cleanupPolicy,
        @Min(1) Integer minInSyncReplicas
) {
    public Map<String, String> toConfig() {
        var result = new java.util.LinkedHashMap<String, String>();
        if (retentionMs != null) result.put("retention.ms", retentionMs.toString());
        if (cleanupPolicy != null) result.put("cleanup.policy", cleanupPolicy);
        if (minInSyncReplicas != null) result.put("min.insync.replicas", minInSyncReplicas.toString());
        return result;
    }
}
