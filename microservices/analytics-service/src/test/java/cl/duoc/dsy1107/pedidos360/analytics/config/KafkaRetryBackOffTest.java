package cl.duoc.dsy1107.pedidos360.analytics.config;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import org.junit.jupiter.api.Test;
import org.springframework.util.backoff.BackOffExecution;

class KafkaRetryBackOffTest {
    @Test
    void returnsExactlyThreeExponentialRetryDelaysByDefault() {
        var retry = new KafkaMessagingProperties.Retry(
                3, Duration.ofMillis(250), Duration.ofSeconds(2), 2.0);
        var execution = KafkaConfiguration.retryBackOff(retry).start();

        assertThat(new long[] {
                execution.nextBackOff(),
                execution.nextBackOff(),
                execution.nextBackOff(),
                execution.nextBackOff()
        }).containsExactly(250L, 500L, 1000L, BackOffExecution.STOP);
    }

    @Test
    void respectsConfiguredMaximumInterval() {
        var retry = new KafkaMessagingProperties.Retry(
                4, Duration.ofMillis(250), Duration.ofMillis(750), 2.0);
        var execution = KafkaConfiguration.retryBackOff(retry).start();

        assertThat(new long[] {
                execution.nextBackOff(),
                execution.nextBackOff(),
                execution.nextBackOff(),
                execution.nextBackOff(),
                execution.nextBackOff()
        }).containsExactly(250L, 500L, 750L, 750L, BackOffExecution.STOP);
    }
}
