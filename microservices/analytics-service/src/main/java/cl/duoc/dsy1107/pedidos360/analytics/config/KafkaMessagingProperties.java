package cl.duoc.dsy1107.pedidos360.analytics.config;

import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "pedidos360.kafka")
public record KafkaMessagingProperties(
        Topics topics,
        Duration publishTimeout,
        Retry retry
) {

    public record Topics(String solicitudesEvents, String solicitudesAnalytics) {}

    public record Retry(
            int maxRetries,
            Duration initialInterval,
            Duration maxInterval,
            double multiplier
    ) {}
}
