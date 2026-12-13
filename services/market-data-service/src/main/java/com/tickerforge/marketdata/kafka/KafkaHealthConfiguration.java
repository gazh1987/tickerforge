package com.tickerforge.marketdata.kafka;

import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.DescribeClusterOptions;
import org.springframework.boot.health.contributor.Health;
import org.springframework.boot.health.contributor.HealthIndicator;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.KafkaAdmin;

/** Reports whether the service can discover brokers using its configured Kafka connection. */
@Configuration(proxyBeanMethods = false)
class KafkaHealthConfiguration {

    // Bound the probe so an unreachable broker does not hold up the Actuator response.
    private static final int HEALTH_TIMEOUT_MILLIS = 2_000;

    /**
     * Spring creates this client during context setup so the health probe can check the same Kafka cluster the
     * service uses.
     */
    @Bean(destroyMethod = "close")
    Admin kafkaHealthAdmin(KafkaAdmin kafkaAdmin) {
        return Admin.create(kafkaAdmin.getConfigurationProperties());
    }

    /**
     * Spring registers this indicator at startup. Actuator runs its bounded broker lookup on health checks to
     * report whether Kafka is reachable.
     */
    @Bean
    HealthIndicator kafkaHealthIndicator(Admin kafkaHealthAdmin) {
        return () -> {
            try {
                var options = new DescribeClusterOptions().timeoutMs(HEALTH_TIMEOUT_MILLIS);
                var nodes = kafkaHealthAdmin.describeCluster(options).nodes()
                        .get(HEALTH_TIMEOUT_MILLIS, TimeUnit.MILLISECONDS);
                return nodes.isEmpty() ? Health.down().build() : Health.up().build();
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                return Health.down().build();
            } catch (ExecutionException | TimeoutException unavailable) {
                return Health.down().build();
            }
        };
    }
}
