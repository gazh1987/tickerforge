package com.tickerforge.marketdata;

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

    /** Creates a dedicated admin client from the service's Kafka settings. */
    @Bean(destroyMethod = "close")
    Admin kafkaHealthAdmin(KafkaAdmin kafkaAdmin) {
        return Admin.create(kafkaAdmin.getConfigurationProperties());
    }

    /** Reports Kafka as up when the bounded lookup returns at least one broker. */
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
