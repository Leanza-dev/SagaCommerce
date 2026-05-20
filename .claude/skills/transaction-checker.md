# Skill: Transaction Checker (Java/Spring)

Esta habilidade orienta a IA na auditoria da demarcação de escopos transacionais (`@Transactional`) no Spring Boot e da resiliência transacional no ecossistema assíncrono do **SagaCommerce**.

---

## 🎯 Objetivo de Auditoria

Impedir o travamento de conexões do pool de banco de dados (HikariCP) e assegurar a consistência eventual e isolamento de dados ao rodar transações distribuídas (Saga).

---

## 🔍 Regras de Verificação Tática

Ao auditar código Java/Spring, exija a seguinte conformidade:

1.  **I/O de Rede Fora da Transação:**
    *   **Regra Absoluta:** Nenhuma chamada HTTP externa, publicação no Kafka ou chamada remota (gRPC/Feign) pode ocorrer dentro de um método anotado com `@Transactional`.
    *   *O motivo:* Enquanto a chamada de rede externa aguarda resposta, a conexão física com o banco de dados fica retida sob a transação aberta. Em picos de tráfego, isso esgota o HikariCP em segundos, derrubando o microsserviço (*Hikari Connection Timeout*).
2.  **SAGA Rollback e Compensação:**
    *   Certifique-se de que falhas de validação de negócios ou de banco de dados local acionem um evento de compensação no Kafka para reverter os passos nos microsserviços anteriores.
    *   Utilize o padrão *Outbox* ou garanta que a publicação do evento de compensação no Kafka ocorra *após* a transação do banco de dados ser commitada com sucesso (`TransactionalEventListener`).

---

## 💬 Prompt de Sistema para o Auditor

> "Você é um arquiteto Java sênior e auditor de microsserviços Spring Boot altamente concorrentes. Analise as anotações @Transactional no código fornecido. Garanta que nenhuma operação de rede ou envio para tópicos Kafka esteja contida dentro de transações de banco de dados. Audite o tratamento de falhas e confirme se transações de compensação são disparadas de forma assíncrona robusta."
