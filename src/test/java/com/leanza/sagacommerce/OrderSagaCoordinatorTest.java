package com.leanza.sagacommerce;

import com.leanza.sagacommerce.config.KafkaConfig;
import com.leanza.sagacommerce.model.OrderEvent;
import com.leanza.sagacommerce.repository.ProcessedMessageRepository;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.listener.KafkaMessageListenerContainer;
import org.springframework.kafka.listener.MessageListener;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.kafka.test.utils.ContainerTestUtils;
import org.springframework.kafka.test.utils.KafkaTestUtils;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.ActiveProfiles;

import java.math.BigDecimal;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest
@DirtiesContext
@EmbeddedKafka(partitions = 1, brokerProperties = { "listeners=PLAINTEXT://localhost:9092", "port=9092" })
public class OrderSagaCoordinatorTest {

    @Autowired
    private OrderSagaCoordinator coordinator;

    @Autowired
    private ProcessedMessageRepository repository;

    @Autowired
    private EmbeddedKafkaBroker embeddedKafkaBroker;

    private BlockingQueue<ConsumerRecord<String, OrderEvent>> records;
    private KafkaMessageListenerContainer<String, OrderEvent> container;

    @BeforeEach
    void setUp() {
        repository.deleteAll();

        // Configura um consumidor temporario para ler o topico de estorno (payment-refund)
        Map<String, Object> consumerProps = KafkaTestUtils.consumerProps("test-group", "true", embeddedKafkaBroker);
        DefaultKafkaConsumerFactory<String, OrderEvent> cf = new DefaultKafkaConsumerFactory<>(consumerProps);
        
        ContainerProperties containerProperties = new ContainerProperties(KafkaConfig.TOPIC_PAYMENT_REFUND);
        container = new KafkaMessageListenerContainer<>(cf, containerProperties);
        
        records = new LinkedBlockingQueue<>();
        container.setupMessageListener((MessageListener<String, OrderEvent>) records::add);
        container.start();
        
        ContainerTestUtils.waitForAssignment(container, embeddedKafkaBroker.getPartitionsPerTopic());
    }

    @AfterEach
    void tearDown() {
        container.stop();
        repository.deleteAll();
    }

    @Test
    void whenDuplicateInventoryFailedEvent_thenCompensateOnlyOnce() throws InterruptedException {
        // Arrange
        UUID orderId = UUID.randomUUID();
        UUID eventId = UUID.randomUUID();
        OrderEvent failedEvent = new OrderEvent(eventId, orderId, UUID.randomUUID(), BigDecimal.TEN, "INVENTORY_FAILED");

        // Act - Simulamos o Kafka entregando a mesmíssima mensagem 3 vezes (Duplicate Delivery / Retry Storm)
        coordinator.handleInventoryFailed(failedEvent);
        coordinator.handleInventoryFailed(failedEvent);
        coordinator.handleInventoryFailed(failedEvent);

        // Assert - Apenas 1 registro de Idempotência deve existir
        assertThat(repository.count()).isEqualTo(1);
        
        // Assert - Apenas 1 mensagem de estorno (payment-refund) deve ter sido publicada
        ConsumerRecord<String, OrderEvent> firstRefund = records.poll(3, TimeUnit.SECONDS);
        assertThat(firstRefund).isNotNull();
        assertThat(firstRefund.value().orderId()).isEqualTo(orderId);

        // Nao deve haver uma segunda mensagem no topico
        ConsumerRecord<String, OrderEvent> secondRefund = records.poll(1, TimeUnit.SECONDS);
        assertThat(secondRefund).isNull();
    }
}
