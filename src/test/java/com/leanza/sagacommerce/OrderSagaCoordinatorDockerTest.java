package com.leanza.sagacommerce;

import com.leanza.sagacommerce.config.KafkaConfig;
import com.leanza.sagacommerce.model.OrderEvent;
import com.leanza.sagacommerce.repository.ProcessedMessageRepository;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.listener.KafkaMessageListenerContainer;
import org.springframework.kafka.listener.MessageListener;
import org.springframework.kafka.support.serializer.JsonDeserializer;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.KafkaContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import java.math.BigDecimal;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Integration test using a real Kafka broker spawned via Testcontainers.
 *
 * <p>Unlike EmbeddedKafka (which mocks the broker in-process), Testcontainers
 * starts a real Kafka Docker container, providing a much higher fidelity
 * environment for verifying idempotency and saga compensation logic.
 *
 * <p><b>Prerequisite:</b> Docker Desktop must be running on the host machine.
 * The test will be skipped automatically if Docker is not available.
 */
@SpringBootTest(classes = SagaCommerceApplication.class)
@Testcontainers
class OrderSagaCoordinatorDockerTest {

    /**
     * A real Kafka broker running inside a Docker container.
     * Confluent Platform image is used to align with the production stack.
     * The @Container annotation makes Testcontainers manage the lifecycle.
     */
    @Container
    static final KafkaContainer kafka = new KafkaContainer(
            DockerImageName.parse("confluentinc/cp-kafka:7.6.1")
    );

    /**
     * Dynamically overrides Spring's kafka.bootstrap-servers property to point
     * to the Testcontainers broker before the ApplicationContext is loaded.
     */
    @DynamicPropertySource
    static void kafkaProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.kafka.bootstrap-servers", kafka::getBootstrapServers);
    }

    @Autowired
    private OrderSagaCoordinator coordinator;

    @Autowired
    private ProcessedMessageRepository repository;

    private BlockingQueue<ConsumerRecord<String, OrderEvent>> records;
    private KafkaMessageListenerContainer<String, OrderEvent> container;

    @BeforeEach
    void setUp() {
        repository.deleteAll();

        // Build a real consumer against the Testcontainers broker.
        Map<String, Object> consumerProps = new HashMap<>();
        consumerProps.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers());
        consumerProps.put(ConsumerConfig.GROUP_ID_CONFIG, "tc-test-group");
        consumerProps.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        consumerProps.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        consumerProps.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, JsonDeserializer.class);
        consumerProps.put(JsonDeserializer.TRUSTED_PACKAGES, "*");
        consumerProps.put(JsonDeserializer.VALUE_DEFAULT_TYPE, OrderEvent.class.getName());

        DefaultKafkaConsumerFactory<String, OrderEvent> cf = new DefaultKafkaConsumerFactory<>(consumerProps);

        ContainerProperties containerProperties = new ContainerProperties(KafkaConfig.TOPIC_PAYMENT_REFUND);
        container = new KafkaMessageListenerContainer<>(cf, containerProperties);

        records = new LinkedBlockingQueue<>();
        container.setupMessageListener((MessageListener<String, OrderEvent>) records::add);
        container.start();
    }

    @AfterEach
    void tearDown() {
        container.stop();
        repository.deleteAll();
    }

    @Test
    @DisplayName("Idempotency: duplicate INVENTORY_FAILED events must trigger compensation exactly once")
    void whenDuplicateInventoryFailedEvent_thenCompensateOnlyOnce() throws InterruptedException {
        // Arrange — build a realistic event
        UUID orderId = UUID.randomUUID();
        UUID eventId = UUID.randomUUID();
        OrderEvent failedEvent = new OrderEvent(
                eventId, orderId, UUID.randomUUID(), BigDecimal.valueOf(199.99), "INVENTORY_FAILED"
        );

        // Act — simulate a Kafka retry storm: same message delivered 3 times
        coordinator.handleInventoryFailed(failedEvent);
        coordinator.handleInventoryFailed(failedEvent);
        coordinator.handleInventoryFailed(failedEvent);

        // Assert — exactly one idempotency record must exist in the DB
        assertThat(repository.count())
                .as("Idempotency store must record exactly one processed event")
                .isEqualTo(1);

        // Assert — exactly one refund message must have been published to Kafka
        ConsumerRecord<String, OrderEvent> firstRefund = records.poll(5, TimeUnit.SECONDS);
        assertThat(firstRefund)
                .as("A compensation (payment-refund) event must have been published")
                .isNotNull();
        assertThat(firstRefund.value().orderId())
                .as("The refund event must reference the correct order")
                .isEqualTo(orderId);

        // Assert — there must NOT be a second refund message
        ConsumerRecord<String, OrderEvent> secondRefund = records.poll(2, TimeUnit.SECONDS);
        assertThat(secondRefund)
                .as("No duplicate compensation events must be published")
                .isNull();
    }
}
