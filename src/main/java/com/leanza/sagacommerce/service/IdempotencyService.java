package com.leanza.sagacommerce.service;

import com.leanza.sagacommerce.model.ProcessedMessage;
import com.leanza.sagacommerce.repository.ProcessedMessageRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

@Service
public class IdempotencyService {

    private static final Logger logger = LoggerFactory.getLogger(IdempotencyService.class);
    private final ProcessedMessageRepository repository;

    public IdempotencyService(ProcessedMessageRepository repository) {
        this.repository = repository;
    }

    /**
     * Attempts to save the idempotency key atomically in a new transaction.
     * Returns true if it is a new event.
     * Returns false if the database rejects it due to Constraint Violation (duplicate message).
     */
    @Transactional(propagation = Propagation.REQUIRES_NEW)
    public boolean checkAndSave(String messageId) {
        try {
            repository.saveAndFlush(new ProcessedMessage(messageId));
            return true;
        } catch (DataIntegrityViolationException e) {
            logger.warn("Idempotency Check Failed: Message {} already processed. (Duplicate Delivery Detected)", messageId);
            return false;
        }
    }
}
