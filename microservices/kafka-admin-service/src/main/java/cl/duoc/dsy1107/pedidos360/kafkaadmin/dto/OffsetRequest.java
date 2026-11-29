package cl.duoc.dsy1107.pedidos360.kafkaadmin.dto;

import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.Size;
import java.util.Map;

public record OffsetRequest(
        @Size(min = 1) Map<String, Map<Integer, @Min(0) Long>> offsets
) {}
