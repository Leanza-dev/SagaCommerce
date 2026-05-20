# CLAUDE.md - SagaCommerce AI Guide

Este documento estabelece as diretrizes de governança, arquitetura e desenvolvimento para qualquer agente de IA operando no repositório **SagaCommerce**. Como Tech Lead deste projeto, exijo conformidade absoluta com as regras abaixo.

---

## 🏗️ Diretrizes de Arquitetura (Java, Spring & Kafka)

O **SagaCommerce** é um ecossistema transacional distribuído estruturado em microsserviços usando Java, Spring Boot, Spring Cloud e Apache Kafka aplicando o padrão transacional distribuído SAGA Coreografado.

*   **Comunicação Orientada a Eventos:** Uso de tópicos no Apache Kafka para coordenação de estado e transações compensatórias.
*   **Idempotência Rígida:** Mecanismos robustos para garantir que mensagens Kafka duplicadas não causem efeitos colaterais nos bancos de dados de Produção.
*   **Persistence Layer:** Spring Data JPA / Hibernate configurado de forma eficiente para transações curtas.

---

## 🚫 Regras Inquebráveis (Guardrails)

1.  **I/O Bloqueante Proibido em Transações:** Nenhuma operação de rede bloqueante externa (chamadas HTTP externas REST/gRPC) pode ser feita de dentro do contexto de uma transação ativa do Spring (`@Transactional`).
2.  **Tratamento de Idempotência Obrigatório:** Consumidores do Kafka devem validar e persistir o identificador de idempotência de forma atômica no banco de dados antes de processar qualquer lógica de negócio.
3.  **Proibição de Threads Manual sem Lifecycle:** Não instancie `Thread` ou use executores genéricos de forma desgovernada. Utilize os pools gerenciados pelo Spring (`ThreadPoolTaskExecutor`) ou componentes assíncronos oficiais.
4.  **Resiliência Baseada em Fallbacks:** Todas as integrações com Kafka devem ter políticas de retentativa (`RetryTemplate` ou tópicos DLT) configuradas para garantir que nenhuma transação distribuída falhe silenciosamente.

---

## 🛠️ Comandos Frequentes

*   **Compilar & Instalar:** `mvn clean install`
*   **Compilar Sem Testes:** `mvn clean package -DskipTests`
*   **Executar Testes:** `mvn test`
*   **Executar Projetos Spring:** `mvn spring-boot:run` em cada diretório de microsserviço.
*   **Linter/Formatação:** `mvn spotless:apply` (se configurado) ou verificação básica de estilos do Java.
