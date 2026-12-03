package cl.duoc.dsy1107.pedidos360.kafkaadmin.controller;

import cl.duoc.dsy1107.pedidos360.kafkaadmin.dto.OffsetRequest;
import cl.duoc.dsy1107.pedidos360.kafkaadmin.dto.PartitionRequest;
import cl.duoc.dsy1107.pedidos360.kafkaadmin.dto.TopicConfigRequest;
import cl.duoc.dsy1107.pedidos360.kafkaadmin.dto.TopicCreateRequest;
import cl.duoc.dsy1107.pedidos360.kafkaadmin.service.KafkaAdminService;
import jakarta.validation.Valid;
import java.util.List;
import java.util.Map;
import org.springframework.http.HttpStatus;
import org.springframework.validation.annotation.Validated;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/admin")
@Validated
public class KafkaAdminController {
    private final KafkaAdminService service;

    public KafkaAdminController(KafkaAdminService service) {
        this.service = service;
    }

    @GetMapping("/cluster")
    public Map<String, Object> cluster() { return service.cluster(); }

    @GetMapping("/topics")
    public List<Map<String, Object>> topics() { return service.topics(); }

    @GetMapping("/topics/{name}")
    public Map<String, Object> topic(@PathVariable String name) { return service.topic(name); }

    @PostMapping("/topics")
    @ResponseStatus(HttpStatus.CREATED)
    public Map<String, Object> createTopic(@Valid @RequestBody TopicCreateRequest request) {
        if (request == null) {
            throw new IllegalArgumentException("La solicitud de creación del topic es obligatoria");
        }
        service.createTopic(request);
        return Map.of("name", request.name(), "status", "created");
    }

    @PutMapping("/topics/{name}/config")
    public Map<String, Object> alterTopicConfig(
            @PathVariable String name,
            @Valid @RequestBody TopicConfigRequest request) {
        service.alterTopicConfig(name, request);
        return Map.of("name", name, "status", "config-updated");
    }

    @PutMapping("/topics/{name}/partitions")
    public Map<String, Object> increasePartitions(
            @PathVariable String name,
            @Valid @RequestBody PartitionRequest request) {
        service.increasePartitions(name, request);
        return Map.of("name", name, "status", "partitions-updated");
    }

    @DeleteMapping("/topics/{name}")
    @ResponseStatus(HttpStatus.NO_CONTENT)
    public void deleteTopic(@PathVariable String name) { service.deleteTopic(name); }

    @GetMapping("/groups")
    public List<Map<String, Object>> groups() { return service.groups(); }

    @GetMapping("/groups/{groupId}")
    public Map<String, Object> group(@PathVariable String groupId) { return service.group(groupId); }

    @GetMapping("/groups/{groupId}/offsets")
    public List<Map<String, Object>> groupOffsets(@PathVariable String groupId) {
        return service.groupOffsets(groupId);
    }

    @PutMapping("/groups/{groupId}/offsets")
    public Map<String, Object> alterOffsets(
            @PathVariable String groupId,
            @Valid @RequestBody OffsetRequest request) {
        if (request == null) {
            throw new IllegalArgumentException("La solicitud de offsets es obligatoria");
        }
        service.alterOffsets(groupId, request);
        return Map.of("groupId", groupId, "status", "offsets-updated");
    }

    @DeleteMapping("/groups/{groupId}")
    @ResponseStatus(HttpStatus.NO_CONTENT)
    public void deleteGroup(@PathVariable String groupId) { service.deleteGroup(groupId); }
}
