package cl.duoc.dsy1107.pedidos360.kafkaadmin.dto;

import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Size;
import java.util.Map;

public record TopicCreateRequest(
        @NotBlank @Size(min = 3, max = 120)
        @Pattern(regexp = "^[a-zA-Z0-9._-]+$", message = "name contiene caracteres invalidos")
        String name,
        @NotNull @Min(1) @Max(100) Integer partitions,
        @NotNull @Min(1) @Max(3) Integer replicationFactor,
        Map<@NotBlank String, @NotBlank String> config
) {}
