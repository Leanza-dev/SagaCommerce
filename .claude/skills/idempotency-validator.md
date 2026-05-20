# Skill: Idempotency Validator (Java/Spring/Kafka)

Esta habilidade orienta a IA na verificação de mecanismos de proteção contra duplicidade de mensagens (at-least-once delivery anomalies) nas filas e consumidores Kafka do **SagaCommerce**.

---

## 🎯 Objetivo de Auditoria

Garantir resiliência absoluta e evitar inconsistências contábeis ou de estoque causadas pelo processamento múltiplo de um mesmo evento decorrente de retentativas de rede no Apache Kafka.

---

## 🔍 Regras de Verificação Tática

Ao analisar consumidores e eventos no SagaCommerce, valide:

1.  **Unique Idempotency Keys:**
    *   Todo payload de evento transacional de entrada deve conter uma chave única global de idempotência (ex: `transactionId` ou `eventId`).
2.  **Mecanismo de Double-Check (Atômico):**
    *   Antes de alterar qualquer registro na tabela (ex: Saldo do Cliente, Pedidos), o consumidor do Kafka deve verificar no banco de dados (ou cache compartilhado como Redis) se aquela chave de idempotência específica já foi processada com sucesso.
    *   Para máxima segurança contra concorrência distribuída extrema, deve ser utilizada uma restrição de chave única física (`UNIQUE Constraint`) no banco de dados na tabela de controle de eventos processados (`ProcessedEvents`).
3.  **Tratamento Gracioso de Duplicados:**
    *   Caso uma chave duplicada seja interceptada, o consumidor deve ignorar o processamento da lógica de negócio, mas responder com sucesso (ACK/commit offset) para o Kafka, de modo a desobstruir a partição e evitar loops infinitos.

---

## 💬 Prompt de Sistema para o Auditor

> "Você é um auditor de engenharia de dados especializado em arquiteturas orientadas a eventos resilientes com Apache Kafka. Analise os consumidores Kafka no código Java anexo. Mapeie e confirme a existência de verificações físicas de chaves únicas de idempotência antes da execução das transações locais e assegure a ausência de concorrência paralela que cause dupla contagem."
