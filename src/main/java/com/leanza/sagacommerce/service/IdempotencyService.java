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
     * Tenta salvar a idempotency key de forma atomica em uma nova transacao.
     * Retorna true se for um evento novo.
     * Retorna false se o banco rejeitar por Constraint Violation (mensagem duplicada).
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
