package com.tickerforge.marketdata;

import java.util.Collection;
import java.util.List;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.DescribeClusterOptions;
import org.apache.kafka.clients.admin.DescribeClusterResult;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.internals.KafkaFutureImpl;
import org.junit.jupiter.api.Test;
import org.springframework.boot.health.contributor.Status;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/** Exercises Kafka health reporting with a mocked broker admin client. */
class KafkaHealthConfigurationTest {

    private final Admin admin = mock(Admin.class);
    private final KafkaHealthConfiguration configuration = new KafkaHealthConfiguration();

    /** Verifies that a successful broker lookup reports Kafka as up. */
    @Test
    void reportsUpWhenKafkaReturnsBrokers() {
        givenClusterNodes(KafkaFuture.completedFuture(List.of(new Node(1, "localhost", 9092))));

        assertThat(configuration.kafkaHealthIndicator(admin).health().getStatus()).isEqualTo(Status.UP);
    }

    /** Verifies that an empty broker list reports Kafka as down. */
    @Test
    void reportsDownWhenKafkaReturnsNoBrokers() {
        givenClusterNodes(KafkaFuture.completedFuture(List.of()));

        assertThat(configuration.kafkaHealthIndicator(admin).health().getStatus()).isEqualTo(Status.DOWN);
    }

    /** Verifies that a broker lookup failure reports Kafka as down without returning connection details. */
    @Test
    void reportsDownWithoutExposingConnectionDetailsWhenKafkaFails() {
        var failedLookup = new KafkaFutureImpl<Collection<Node>>();
        failedLookup.completeExceptionally(new IllegalStateException("Connection unavailable"));
        givenClusterNodes(failedLookup);

        var health = configuration.kafkaHealthIndicator(admin).health();

        assertThat(health.getStatus()).isEqualTo(Status.DOWN);
        assertThat(health.getDetails()).isEmpty();
    }

    /** Stubs the Kafka admin client with the supplied lookup result. */
    private void givenClusterNodes(KafkaFuture<Collection<Node>> nodes) {
        var cluster = mock(DescribeClusterResult.class);
        when(cluster.nodes()).thenReturn(nodes);
        when(admin.describeCluster(any(DescribeClusterOptions.class))).thenReturn(cluster);
    }
}
