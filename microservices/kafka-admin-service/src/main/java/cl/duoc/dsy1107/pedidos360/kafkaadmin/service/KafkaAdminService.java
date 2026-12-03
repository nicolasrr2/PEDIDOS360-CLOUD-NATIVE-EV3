package cl.duoc.dsy1107.pedidos360.kafkaadmin.service;

import cl.duoc.dsy1107.pedidos360.kafkaadmin.dto.OffsetRequest;
import cl.duoc.dsy1107.pedidos360.kafkaadmin.dto.PartitionRequest;
import cl.duoc.dsy1107.pedidos360.kafkaadmin.dto.TopicConfigRequest;
import cl.duoc.dsy1107.pedidos360.kafkaadmin.dto.TopicCreateRequest;
import cl.duoc.dsy1107.pedidos360.kafkaadmin.exception.AdminExceptions;
import cl.duoc.dsy1107.pedidos360.kafkaadmin.exception.AdminExceptions.ConflictException;
import cl.duoc.dsy1107.pedidos360.kafkaadmin.exception.AdminExceptions.ForbiddenException;
import cl.duoc.dsy1107.pedidos360.kafkaadmin.exception.AdminExceptions.NotFoundException;
import cl.duoc.dsy1107.pedidos360.kafkaadmin.exception.AdminExceptions.UnavailableException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.admin.AlterConfigOp;
import org.apache.kafka.clients.admin.AlterConfigsOptions;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.ConfigEntry;
import org.apache.kafka.clients.admin.ConsumerGroupDescription;
import org.apache.kafka.clients.admin.ConsumerGroupListing;
import org.apache.kafka.clients.admin.CreatePartitionsOptions;
import org.apache.kafka.clients.admin.DeleteTopicsOptions;
import org.apache.kafka.clients.admin.DescribeTopicsOptions;
import org.apache.kafka.clients.admin.ListTopicsOptions;
import org.apache.kafka.clients.admin.NewPartitions;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.TopicPartitionInfo;
import org.apache.kafka.common.config.ConfigResource;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

@Service
public class KafkaAdminService {
    private static final Set<String> ESSENTIAL_TOPICS = Set.of(
            "pedidos360.solicitudes.events",
            "pedidos360.solicitudes.analytics",
            "pedidos360.solicitudes.events.DLT",
            "pedidos360.solicitudes.analytics.DLT"
    );
    private static final Set<String> ESSENTIAL_GROUPS = Set.of(
            "pedidos360-analytics", "pedidos360-metrics"
    );
    private static final Set<String> ALLOWED_TOPIC_CONFIG = Set.of(
            "retention.ms", "cleanup.policy", "min.insync.replicas"
    );
    private static final int DEFAULT_MIN_ISR = 2;

    private final Admin admin;
    private final long timeoutMs;

    public KafkaAdminService(Admin admin,
                             @Value("${pedidos360.kafka.admin.timeout-ms:5000}") long timeoutMs) {
        this.admin = admin;
        this.timeoutMs = timeoutMs;
    }

    public Map<String, Object> cluster() {
        try {
            var describe = admin.describeCluster();
            var nodes = describe.nodes().get(timeoutMs, TimeUnit.MILLISECONDS);
            var brokers = new ArrayList<Map<String, Object>>();
            for (var node : nodes) {
                brokers.add(Map.of("id", node.id(), "host", node.host(), "port", node.port()));
            }
            return Map.of(
                    "clusterId", describe.clusterId().get(timeoutMs, TimeUnit.MILLISECONDS),
                    "controller", describe.controller().get(timeoutMs, TimeUnit.MILLISECONDS).id(),
                    "brokers", brokers
            );
        } catch (java.util.concurrent.TimeoutException ex) {
            throw new AdminExceptions.TimeoutException("Kafka AdminClient excedio el timeout del cluster");
        } catch (ExecutionException ex) {
            throw unavailable(ex);
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            throw unavailable(ex);
        }
    }

    public List<Map<String, Object>> topics() {
        try {
            var result = admin.listTopics(new ListTopicsOptions().listInternal(false))
                    .names().get(timeoutMs, TimeUnit.MILLISECONDS);
            var names = new ArrayList<>(result);
            Collections.sort(names);
            var descriptions = admin.describeTopics(names,
                            new DescribeTopicsOptions().timeoutMs((int) timeoutMs))
                    .allTopicNames().get(timeoutMs, TimeUnit.MILLISECONDS);
            var output = new ArrayList<Map<String, Object>>();
            for (var name : names) {
                var description = descriptions.get(name);
                if (description != null) {
                    output.add(topicSummary(name, description));
                }
            }
            return output;
        } catch (java.util.concurrent.TimeoutException ex) {
            throw new AdminExceptions.TimeoutException("Kafka AdminClient excedio el timeout al listar topics");
        } catch (ExecutionException ex) {
            throw unavailable(ex);
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            throw unavailable(ex);
        }
    }

    public Map<String, Object> topic(String name) {
        validateName(name);
        try {
            var topicDescriptions = admin.describeTopics(List.of(name))
                    .allTopicNames().get(timeoutMs, TimeUnit.MILLISECONDS);
            var description = topicDescriptions.get(name);
            if (description == null) throw new NotFoundException("El topic " + name + " no existe");

            var configResource = new ConfigResource(ConfigResource.Type.TOPIC, name);
            var configs = admin.describeConfigs(List.of(configResource))
                    .all().get(timeoutMs, TimeUnit.MILLISECONDS).get(configResource);
            var configOutput = new LinkedHashMap<String, Object>();
            if (configs != null) {
                for (var entry : configs.entries()) {
                    if (ALLOWED_TOPIC_CONFIG.contains(entry.name())) {
                        configOutput.put(entry.name(), entry.value());
                    }
                }
            }
            var output = new LinkedHashMap<String, Object>(topicSummary(name, description));
            output.put("config", configOutput);
            return output;
        } catch (java.util.concurrent.TimeoutException ex) {
            throw new AdminExceptions.TimeoutException("Kafka AdminClient excedio el timeout al inspeccionar el topic");
        } catch (ExecutionException ex) {
            var cause = ex.getCause();
            if (cause != null && cause.getMessage() != null
                    && cause.getMessage().toLowerCase().contains("unknown topic")) {
                throw new NotFoundException("El topic " + name + " no existe");
            }
            throw unavailable(ex);
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            throw unavailable(ex);
        }
    }

    public void createTopic(TopicCreateRequest request) {
        if (request == null) {
            throw new IllegalArgumentException("La solicitud de creación del topic es obligatoria");
        }
        validateName(request.name());
        if (ESSENTIAL_TOPICS.contains(request.name())) {
            throw new ConflictException("No se permite recrear o reemplazar un topic esencial");
        }
        int rf = request.replicationFactor();
        int partitions = request.partitions();
        if (rf > 3) throw new IllegalArgumentException("El replication factor no puede superar 3");
        var configs = new LinkedHashMap<String, String>();
        if (request.config() != null) {
            for (var entry : request.config().entrySet()) {
                if (!ALLOWED_TOPIC_CONFIG.contains(entry.getKey())) {
                    throw new IllegalArgumentException("Configuracion no permitida: " + entry.getKey());
                }
                configs.put(entry.getKey(), entry.getValue());
            }
        }
        String configuredMinIsr = configs.get("min.insync.replicas");
        int effectiveMinIsr = configuredMinIsr == null
                ? Math.min(DEFAULT_MIN_ISR, rf)
                : parseMinIsr(configuredMinIsr);
        if (effectiveMinIsr < 1 || effectiveMinIsr > rf) {
            throw new IllegalArgumentException("min ISR debe estar entre 1 y el factor de replicacion");
        }
        configs.put("min.insync.replicas", Integer.toString(effectiveMinIsr));
        try {
            var existing = admin.listTopics().names().get(timeoutMs, TimeUnit.MILLISECONDS);
            if (existing.contains(request.name())) {
                throw new ConflictException("El topic " + request.name() + " ya existe");
            }
            admin.createTopics(List.of(new NewTopic(request.name(), partitions, (short) rf).configs(configs)))
                    .all().get(timeoutMs, TimeUnit.MILLISECONDS);
        } catch (java.util.concurrent.TimeoutException ex) {
            throw new AdminExceptions.TimeoutException("Kafka AdminClient excedio el timeout al crear el topic");
        } catch (ExecutionException ex) {
            throw unavailable(ex);
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            throw unavailable(ex);
        }
    }

    public void alterTopicConfig(String name, TopicConfigRequest request) {
        validateProtectedTopicMutation(name);
        if (request.toConfig().isEmpty()) {
            throw new IllegalArgumentException("Debe proporcionar al menos una configuracion");
        }
        var resource = new ConfigResource(ConfigResource.Type.TOPIC, name);
        var operations = new ArrayList<AlterConfigOp>();
        for (var entry : request.toConfig().entrySet()) {
            if ("min.insync.replicas".equals(entry.getKey())) {
                int value = Integer.parseInt(entry.getValue());
                var rf = topic(name).get("replicationFactor");
                if (rf instanceof Integer && value > (Integer) rf) {
                    throw new IllegalArgumentException("min ISR no puede superar el factor de replicacion");
                }
            }
            operations.add(new AlterConfigOp(new ConfigEntry(entry.getKey(), entry.getValue()),
                    AlterConfigOp.OpType.SET));
        }
        try {
            admin.incrementalAlterConfigs(Map.of(resource, operations),
                    new AlterConfigsOptions().timeoutMs((int) timeoutMs))
                    .all().get(timeoutMs, TimeUnit.MILLISECONDS);
        } catch (java.util.concurrent.TimeoutException ex) {
            throw new AdminExceptions.TimeoutException("Kafka AdminClient excedio el timeout al modificar el topic");
        } catch (ExecutionException ex) {
            throw unavailable(ex);
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            throw unavailable(ex);
        }
    }

    public void increasePartitions(String name, PartitionRequest request) {
        validateProtectedTopicMutation(name);
        int current = (int) topic(name).get("partitionCount");
        if (request.partitions() <= current) {
            throw new ConflictException("Solo se permiten aumentos; particiones actuales=" + current);
        }
        try {
            admin.createPartitions(Map.of(name, NewPartitions.increaseTo(request.partitions())),
                            new CreatePartitionsOptions().timeoutMs((int) timeoutMs))
                    .all().get(timeoutMs, TimeUnit.MILLISECONDS);
        } catch (java.util.concurrent.TimeoutException ex) {
            throw new AdminExceptions.TimeoutException("Kafka AdminClient excedio el timeout al aumentar particiones");
        } catch (ExecutionException ex) {
            throw unavailable(ex);
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            throw unavailable(ex);
        }
    }

    public void deleteTopic(String name) {
        validateName(name);
        if (!name.startsWith("ev3-admin-test-") || ESSENTIAL_TOPICS.contains(name)) {
            throw new ForbiddenException("Solo se permiten eliminar topics temporales ev3-admin-test-*");
        }
        try {
            if (!admin.listTopics().names().get(timeoutMs, TimeUnit.MILLISECONDS).contains(name)) {
                throw new NotFoundException("El topic " + name + " no existe");
            }
            admin.deleteTopics(List.of(name), new DeleteTopicsOptions().timeoutMs((int) timeoutMs))
                    .all().get(timeoutMs, TimeUnit.MILLISECONDS);
        } catch (java.util.concurrent.TimeoutException ex) {
            throw new AdminExceptions.TimeoutException("Kafka AdminClient excedio el timeout al eliminar el topic");
        } catch (ExecutionException ex) {
            throw unavailable(ex);
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            throw unavailable(ex);
        }
    }

    public List<Map<String, Object>> groups() {
        try {
            var listings = admin.listConsumerGroups().all().get(timeoutMs, TimeUnit.MILLISECONDS);
            var output = new ArrayList<Map<String, Object>>();
            for (var listing : listings) {
                output.add(Map.of("groupId", listing.groupId(),
                        "state", listing.state().map(Object::toString).orElse("UNKNOWN")));
            }
            output.sort((a, b) -> ((String) a.get("groupId")).compareTo((String) b.get("groupId")));
            return output;
        } catch (java.util.concurrent.TimeoutException ex) {
            throw new AdminExceptions.TimeoutException("Kafka AdminClient excedio el timeout al listar grupos");
        } catch (ExecutionException ex) {
            throw unavailable(ex);
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            throw unavailable(ex);
        }
    }

    public Map<String, Object> group(String groupId) {
        validateGroupId(groupId);
        try {
            var result = admin.describeConsumerGroups(List.of(groupId)).describedGroups()
                    .get(groupId).get(timeoutMs, TimeUnit.MILLISECONDS);
            var members = new ArrayList<Map<String, Object>>();
            for (var member : result.members()) members.add(Map.of(
                    "memberId", member.consumerId(),
                    "clientId", member.clientId(),
                    "host", member.host(),
                    "assignment", member.assignment().topicPartitions().stream()
                            .map(TopicPartition::toString).sorted().toList()
            ));
            return Map.of(
                    "groupId", result.groupId(),
                    "state", result.state().toString(),
                    "partitionAssignor", result.partitionAssignor(),
                    "members", members
            );
        } catch (java.util.concurrent.TimeoutException ex) {
            throw new AdminExceptions.TimeoutException("Kafka AdminClient excedio el timeout al describir el grupo");
        } catch (ExecutionException ex) {
            throw unavailable(ex);
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            throw unavailable(ex);
        }
    }

    public List<Map<String, Object>> groupOffsets(String groupId) {
        validateGroupId(groupId);
        var description = describeGroup(groupId);
        var partitions = description.members().stream()
                .flatMap(member -> member.assignment().topicPartitions().stream())
                .distinct().toList();
        if (partitions.isEmpty()) return List.of();
        try {
            var committed = admin.listConsumerGroupOffsets(groupId).partitionsToOffsetAndMetadata()
                    .get(timeoutMs, TimeUnit.MILLISECONDS);
            var endOffsets = admin.listOffsets(partitions.stream().collect(
                            java.util.stream.Collectors.toMap(
                                    tp -> tp, tp -> org.apache.kafka.clients.admin.OffsetSpec.latest())))
                    .all().get(timeoutMs, TimeUnit.MILLISECONDS);
            var output = new ArrayList<Map<String, Object>>();
            for (var partition : partitions) {
                var committedValue = committed.get(partition);
                long current = committedValue == null ? -1 : committedValue.offset();
                long end = endOffsets.get(partition).offset();
                output.add(Map.of(
                        "topic", partition.topic(),
                        "partition", partition.partition(),
                        "committedOffset", current,
                        "endOffset", end,
                        "lag", current < 0 ? -1 : Math.max(0, end - current)
                ));
            }
            output.sort((a, b) -> ((String) a.get("topic")).compareTo((String) b.get("topic")));
            return output;
        } catch (java.util.concurrent.TimeoutException ex) {
            throw new AdminExceptions.TimeoutException("Kafka AdminClient excedio el timeout al consultar offsets");
        } catch (ExecutionException ex) {
            throw unavailable(ex);
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            throw unavailable(ex);
        }
    }

    public void alterOffsets(String groupId, OffsetRequest request) {
        validateGroupId(groupId);
        validateOffsetRequest(request);
        if (!groupId.startsWith("ev3-admin-test-group-")) {
            throw new ForbiddenException("Solo se permiten modificar offsets de grupos temporales ev3-admin-test-group-*");
        }
        var description = describeGroup(groupId);
        if (!description.members().isEmpty()) {
            throw new ConflictException("El grupo esta activo; detenga el consumidor antes de modificar offsets");
        }
        validateOffsetPartitions(request.offsets());
        var offsets = new LinkedHashMap<TopicPartition, OffsetAndMetadata>();
        for (var topicEntry : request.offsets().entrySet()) {
            for (var partitionEntry : topicEntry.getValue().entrySet()) {
                offsets.put(new TopicPartition(topicEntry.getKey(), partitionEntry.getKey()),
                        new OffsetAndMetadata(partitionEntry.getValue()));
            }
        }
        try {
            admin.alterConsumerGroupOffsets(groupId, offsets).all()
                    .get(timeoutMs, TimeUnit.MILLISECONDS);
        } catch (java.util.concurrent.TimeoutException ex) {
            throw new AdminExceptions.TimeoutException("Kafka AdminClient excedio el timeout al modificar offsets");
        } catch (ExecutionException ex) {
            throw unavailable(ex);
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            throw unavailable(ex);
        }
    }

    private void validateOffsetRequest(OffsetRequest request) {
        if (request == null || request.offsets() == null || request.offsets().isEmpty()) {
            throw new IllegalArgumentException("Debe proporcionar offsets no vacios");
        }
        for (var topicEntry : request.offsets().entrySet()) {
            String topic = topicEntry.getKey();
            if (topic == null || topic.isBlank()) {
                throw new IllegalArgumentException("El nombre del topic es obligatorio");
            }
            validateName(topic);
            var partitions = topicEntry.getValue();
            if (partitions == null || partitions.isEmpty()) {
                throw new IllegalArgumentException("Cada topic debe incluir al menos una particion");
            }
            for (var partitionEntry : partitions.entrySet()) {
                if (partitionEntry.getKey() == null || partitionEntry.getKey() < 0) {
                    throw new IllegalArgumentException("El indice de particion debe ser no negativo");
                }
                if (partitionEntry.getValue() == null || partitionEntry.getValue() < 0) {
                    throw new IllegalArgumentException("El offset debe ser no negativo");
                }
            }
        }
    }

    private void validateOffsetPartitions(Map<String, Map<Integer, Long>> requestedOffsets) {
        try {
            var existingTopics = admin.listTopics(new ListTopicsOptions().listInternal(true))
                    .names().get(timeoutMs, TimeUnit.MILLISECONDS);
            for (var topicEntry : requestedOffsets.entrySet()) {
                if (!existingTopics.contains(topicEntry.getKey())) {
                    throw new IllegalArgumentException("El topic " + topicEntry.getKey() + " no existe");
                }
            }
            var descriptions = admin.describeTopics(requestedOffsets.keySet(),
                            new DescribeTopicsOptions().timeoutMs((int) timeoutMs))
                    .allTopicNames().get(timeoutMs, TimeUnit.MILLISECONDS);
            for (var topicEntry : requestedOffsets.entrySet()) {
                var description = descriptions.get(topicEntry.getKey());
                if (description == null) {
                    throw new IllegalArgumentException("El topic " + topicEntry.getKey() + " no existe");
                }
                int partitionCount = description.partitions().size();
                for (Integer partition : topicEntry.getValue().keySet()) {
                    if (partition >= partitionCount) {
                        throw new IllegalArgumentException(
                                "La particion " + partition + " no existe en el topic " + topicEntry.getKey());
                    }
                }
            }
        } catch (java.util.concurrent.TimeoutException ex) {
            throw new AdminExceptions.TimeoutException("Kafka AdminClient excedio el timeout al validar particiones");
        } catch (ExecutionException ex) {
            throw unavailable(ex);
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            throw unavailable(ex);
        }
    }

    private int parseMinIsr(String value) {
        try {
            return Integer.parseInt(value);
        } catch (NumberFormatException ex) {
            throw new IllegalArgumentException("min ISR debe ser un entero positivo", ex);
        }
    }

    public void deleteGroup(String groupId) {
        validateGroupId(groupId);
        if (!groupId.startsWith("ev3-admin-test-group-") || ESSENTIAL_GROUPS.contains(groupId)) {
            throw new ForbiddenException("Solo se permiten eliminar grupos temporales ev3-admin-test-group-*");
        }
        var description = describeGroup(groupId);
        if (!description.members().isEmpty()) {
            throw new ConflictException("El grupo esta activo; detenga el consumidor antes de eliminarlo");
        }
        try {
            admin.deleteConsumerGroups(List.of(groupId)).all()
                    .get(timeoutMs, TimeUnit.MILLISECONDS);
        } catch (java.util.concurrent.TimeoutException ex) {
            throw new AdminExceptions.TimeoutException("Kafka AdminClient excedio el timeout al eliminar el grupo");
        } catch (ExecutionException ex) {
            throw unavailable(ex);
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            throw unavailable(ex);
        }
    }

    private ConsumerGroupDescription describeGroup(String groupId) {
        try {
            return admin.describeConsumerGroups(List.of(groupId)).describedGroups()
                    .get(groupId).get(timeoutMs, TimeUnit.MILLISECONDS);
        } catch (java.util.concurrent.TimeoutException ex) {
            throw new AdminExceptions.TimeoutException("Kafka AdminClient excedio el timeout al describir el grupo");
        } catch (ExecutionException ex) {
            throw unavailable(ex);
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            throw unavailable(ex);
        }
    }

    private Map<String, Object> topicSummary(String name, TopicDescription description) {
        var partitions = new ArrayList<Map<String, Object>>();
        for (TopicPartitionInfo partition : description.partitions()) {
            partitions.add(Map.of(
                    "partition", partition.partition(),
                    "leader", partition.leader() == null ? -1 : partition.leader().id(),
                    "replicas", partition.replicas().stream().map(node -> node.id()).toList(),
                    "isr", partition.isr().stream().map(node -> node.id()).toList()
            ));
        }
        int rf = description.partitions().isEmpty() ? 0
                : description.partitions().get(0).replicas().size();
        return Map.of(
                "name", name,
                "partitionCount", description.partitions().size(),
                "replicationFactor", rf,
                "internal", description.isInternal(),
                "partitions", partitions
        );
    }

    private void validateProtectedTopicMutation(String name) {
        validateName(name);
        try {
            if (!admin.listTopics().names().get(timeoutMs, TimeUnit.MILLISECONDS).contains(name)) {
                throw new NotFoundException("El topic " + name + " no existe");
            }
        } catch (java.util.concurrent.TimeoutException ex) {
            throw new AdminExceptions.TimeoutException("Kafka AdminClient excedio el timeout");
        } catch (ExecutionException ex) {
            throw unavailable(ex);
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            throw unavailable(ex);
        }
        if (ESSENTIAL_TOPICS.contains(name)) {
            throw new ForbiddenException("No se permite modificar un topic esencial de Pedidos360");
        }
    }

    private void validateName(String name) {
        if (name == null || name.length() < 3 || name.length() > 120
                || !name.matches("^[a-zA-Z0-9._-]+$")) {
            throw new IllegalArgumentException("El nombre del topic es invalido");
        }
    }

    private void validateGroupId(String groupId) {
        if (groupId == null || groupId.length() < 3 || groupId.length() > 255
                || !groupId.matches("^[a-zA-Z0-9._-]+$")) {
            throw new IllegalArgumentException("El groupId es invalido");
        }
    }

    private UnavailableException unavailable(Exception ex) {
        var cause = ex.getCause();
        return new UnavailableException(
                "Kafka no disponible: " + (cause == null ? ex.getMessage() : cause.getMessage())
        );
    }
}
