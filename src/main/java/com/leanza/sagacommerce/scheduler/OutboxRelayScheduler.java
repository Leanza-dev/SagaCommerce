package com.leanza.sagacommerce.scheduler;

import com.leanza.sagacommerce.model.OutboxEvent;
import com.leanza.sagacommerce.repository.OutboxRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import java.util.List;

@Component
public class OutboxRelayScheduler {

    private static final Logger logger = LoggerFactory.getLogger(OutboxRelayScheduler.class);

    private final OutboxRepository outboxRepository;
    private final KafkaTemplate<String, String> kafkaTemplate;

    public OutboxRelayScheduler(OutboxRepository outboxRepository, KafkaTemplate<String, String> kafkaTemplate) {
        this.outboxRepository = outboxRepository;
        this.kafkaTemplate = kafkaTemplate;
    }

    @Scheduled(fixedDelayString = "${outbox.poll.delay:2000}")
    @Transactional
    public void processOutbox() {
        List<OutboxEvent> pendingEvents = outboxRepository.findByStatusOrderByCreatedAtAsc(OutboxEvent.OutboxStatus.PENDING);
        
        for (OutboxEvent event : pendingEvents) {
            try {
                // Publish to Kafka
                kafkaTemplate.send(event.getTopic(), event.getAggregateId(), event.getPayload()).get();
                
                // Mark as completed
                event.setStatus(OutboxEvent.OutboxStatus.COMPLETED);
                outboxRepository.save(event);
                
                logger.info("Outbox event {} published and marked as COMPLETED", event.getId());
            } catch (Exception e) {
                logger.error("Failed to publish outbox event {}, will retry next poll", event.getId(), e);
                // By not throwing exception, we allow the loop to process other events,
                // or we could throw/break if we want strict ordering. Strict ordering:
                break;
            }
        }
    }
}
