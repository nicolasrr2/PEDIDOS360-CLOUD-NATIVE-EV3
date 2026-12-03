package cl.duoc.dsy1107.pedidos360.kafkaadmin.service;

import static org.assertj.core.api.Assertions.assertThat;

import cl.duoc.dsy1107.pedidos360.kafkaadmin.dto.TopicCreateRequest;
import java.util.Map;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;

@EnabledIfEnvironmentVariable(named = "KAFKA_REAL_INTEGRATION", matches = "true")
class KafkaAdminRealIntegrationTest {
    private static final String TOPIC =
            "ev3-admin-test-integration-" + System.currentTimeMillis();
    private AdminClient admin;

    @AfterEach
    void cleanup() {
        if (admin != null) {
            try {
                admin.deleteTopics(java.util.List.of(TOPIC)).all().get();
            } catch (Exception ignored) {
            }
            admin.close();
        }
    }

    @Test
    void createsInspectsAndDeletesTemporaryTopic() throws Exception {
        String bootstrap = System.getenv().getOrDefault(
                "KAFKA_BOOTSTRAP_SERVERS", "localhost:9092");
        admin = AdminClient.create(Map.of(
                AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap,
                AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, 5000,
                AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, 5000
        ));
        var service = new KafkaAdminService(admin, 5000);
        service.createTopic(new TopicCreateRequest(TOPIC, 1, 3, Map.of(
                "retention.ms", "60000",
                "cleanup.policy", "delete"
        )));

        var description = service.topic(TOPIC);
        assertThat(description).containsEntry("name", TOPIC);
        assertThat((Integer) description.get("partitionCount")).isEqualTo(1);
        assertThat(((Map<?, ?>) description.get("config")).get("min.insync.replicas"))
                .isEqualTo("2");

        service.deleteTopic(TOPIC);
    }
}
