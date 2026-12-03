package cl.duoc.dsy1107.pedidos360.kafkaadmin.dto;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotEmpty;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotNull;
import java.util.Map;

public record OffsetRequest(
        @NotNull @NotEmpty
        Map<@NotBlank String, @NotNull @NotEmpty Map<
                @NotNull @Min(0) Integer,
                @NotNull @Min(0) Long>> offsets
) {}
