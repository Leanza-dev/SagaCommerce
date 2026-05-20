# Engineering at Scale: SagaCommerce Architecture

Bem-vindo ao *Architecture Decision Record* (ADR) do SagaCommerce. Este documento foca nas decisões tomadas para desacoplar transações em um ambiente de e-commerce resiliente, evitando cascatas de falhas e esgotamento de conexões de banco de dados.

## 1. Desacoplamento de I/O de Rede e Transações ACID
Em arquiteturas ingênuas, é comum observar chamadas a serviços externos (como um Kafka Publisher ou um Client HTTP) dentro de um método anotado com `@Transactional`. Isso é um antipadrão fatal: qualquer pico de latência no Kafka bloquearia o encerramento da transação, travando a conexão com o banco de dados. Sob carga moderada, todo o *Connection Pool* (HikariCP) seria exaurido, tirando o serviço do ar.
- **A Solução (Implementada):** Utilizamos o `TransactionSynchronizationManager` (fase `afterCommit`). O envio do evento assíncrono para o broker de mensageria só é engatilhado no exato milissegundo após o banco de dados confirmar o *commit* da transação.
- **Isolamento de Thread:** O envio para a rede é despachado de forma estritamente assíncrona (`whenComplete`), libertando a *Thread* do Tomcat e a conexão com o banco imediatamente. Aceitamos o *trade-off* de "At-Most-Once delivery" em falhas críticas de JVM (Crash-stop no meio do *hook*), pois essa arquitetura nos fornece um *throughput* massivo com complexidade reduzida (dispensando a manutenção pesada de um *Debezium* ou *Polling* de Outbox Pattern).

## 2. Idempotência Lock-Free (DB-Level Constraints)
No consumo de mensagens assíncronas do padrão Saga, duplicatas são inevitáveis devido a falhas de rede. Sistemas distribuídos precisam ser idempotentes.
- **A Defesa (Implementada):** Evitamos o antipadrão de fazer verificações em memória (`if exists`) que falham perante *Race Conditions* em ambientes *multithread*. Delegamos a garantia de exclusão atômica diretamente para as propriedades ACID do PostgreSQL utilizando `Unique Constraints` no *ID* do evento (`IdempotencyService`). Se duas *Threads* consumirem a mesma mensagem duplicada simultaneamente, o banco lançará uma `DataIntegrityViolationException`. Nós capturamos a exceção silenciosamente e marcamos o evento como processado, evitando dupla cobrança de pagamentos.

## 3. Coreografia Resiliente
Em vez de depender de um orquestrador central e acoplado, utilizamos um **Choreographed Saga Pattern** rodando em cima de tópicos do Apache Kafka. Isso permite que os serviços de Inventário, Pagamento e Carrinho operem de forma independente, reagindo apenas aos eventos globais do sistema (`ORDER_CREATED`, `PAYMENT_APPROVED`, etc), mitigando "Single Points of Failure".
