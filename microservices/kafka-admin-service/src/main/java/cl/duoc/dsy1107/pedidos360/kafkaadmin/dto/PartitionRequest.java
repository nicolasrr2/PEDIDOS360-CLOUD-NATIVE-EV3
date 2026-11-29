package cl.duoc.dsy1107.pedidos360.kafkaadmin.dto;

import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;

public record PartitionRequest(@Min(1) @Max(100) int partitions) {}
