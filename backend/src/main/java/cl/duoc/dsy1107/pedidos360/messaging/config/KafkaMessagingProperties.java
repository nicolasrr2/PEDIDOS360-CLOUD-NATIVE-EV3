package cl.duoc.dsy1107.pedidos360.messaging.config;

import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "pedidos360.kafka")
public record KafkaMessagingProperties(Topics topics, Duration publishTimeout) {

    public record Topics(String solicitudesEvents) {}
}
