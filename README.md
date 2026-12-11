# Pedidos e conciliação de pagamentos (Spring Boot + Kafka + PostgreSQL)

Serviço que recebe pedidos, recebe confirmações de pagamento de um gateway e concilia as duas coisas de forma
assíncrona. O objetivo foi praticar os problemas que aparecem de verdade em integração orientada a eventos:
mensagem duplicada, eventos fora de ordem, dois consumidores mexendo no mesmo registro e mensagem inválida
travando a fila.

**Stack:** Java 21, Spring Boot 3.4, Spring Data JPA, Flyway, PostgreSQL 16, Apache Kafka (KRaft), JUnit 5,
Testcontainers, Docker Compose, GitHub Actions.

```mermaid
flowchart LR
    C[Cliente] -- POST /pedidos --> API
    G[Gateway de pagamento] -- POST /pagamentos --> API
    API -- pedidos.criados --> K[(Kafka)]
    API -- pagamentos.confirmados --> K
    K --> CS[ConciliacaoService]
    CS --> DB[(PostgreSQL)]
    CS -. falha definitiva .-> DLT[tópicos -dlt]
    F[Financeiro] -- GET /conciliacoes?status=DIVERGENTE --> API
```

## Regras

| Situação | Status |
|---|---|
| Pedido criado, nada pago | `AGUARDANDO_PAGAMENTO` |
| Soma dos pagamentos = valor do pedido | `CONCILIADO` |
| Pago menos que o pedido | `PAGAMENTO_PARCIAL` |
| Pago mais que o pedido (ex.: cobrança em duplicidade) | `DIVERGENTE` |
| Pagamento chegou e o pedido ainda não (ou não existe) | `PAGAMENTO_SEM_PEDIDO` |

## Decisões

- **Idempotência.** O gateway e o Kafka podem entregar a mesma mensagem mais de uma vez. Cada evento tem um
  `eventoId`, gravado em `evento_processado` na mesma transação que altera a conciliação. Se já existe, o evento é
  ignorado. Dois pagamentos *diferentes* do mesmo valor continuam contando duas vezes, e é isso que gera `DIVERGENTE`.
- **Ordem.** A chave das mensagens é o id do pedido, então eventos do mesmo pedido ficam na mesma partição de cada
  tópico. Entre os dois tópicos não há ordem, por isso existe `PAGAMENTO_SEM_PEDIDO` e o status é recalculado a cada evento.
- **Concorrência.** O primeiro teste de integração falhou: pedido e pagamento eram consumidos em threads diferentes ao
  mesmo tempo, os dois faziam `findById` sem achar nada, criavam a linha e o segundo `save` apagava o primeiro. Agora a
  linha é criada com `INSERT ... ON CONFLICT DO NOTHING` e lida com `SELECT ... FOR UPDATE`.
- **Mensagens com erro.** `DefaultErrorHandler` tenta 3 vezes com intervalo de 500 ms; mensagem que nem pode ser
  desserializada vai direto para `<tópico>-dlt`, sem travar a partição.
- **Schema** versionado com Flyway, e o Hibernate só valida (`ddl-auto: validate`).

## Rodar

```bash
docker compose up -d                 # Postgres + Kafka
mvn spring-boot:run
# ou tudo em container:
docker compose --profile app up --build
```

```bash
curl -s -X POST localhost:8080/pedidos -H 'content-type: application/json' \
     -d '{"clienteId":"cli-1","valor":250.00}'
curl -s -X POST localhost:8080/pagamentos -H 'content-type: application/json' \
     -d '{"pagamentoId":"pg-1","pedidoId":"<id do pedido>","valor":250.00}'
curl -s localhost:8080/conciliacoes/<id do pedido>
curl -s 'localhost:8080/conciliacoes?status=DIVERGENTE'
```

## Testes

```bash
mvn verify     # precisa de Docker rodando (Testcontainers sobe Postgres e Kafka)
```

- `ConciliacaoTest`: regras de status (unitário, sem Spring).
- `ConciliacaoIntegrationTest`: aplicação inteira com Postgres e Kafka reais: conciliação simples, evento reenviado
  aplicado uma vez só, cobrança em duplicidade, pagamento sem pedido e mensagem inválida indo para a DLT.

## Próximos passos

- **Outbox transacional.** Hoje o pedido é gravado e o evento publicado em seguida; se o Kafka cair entre os dois
  passos, o pedido fica sem evento. A correção é gravar o evento numa tabela `outbox` na mesma transação e publicar a partir dela.
- Job de reconciliação para `PAGAMENTO_SEM_PEDIDO` antigos e métricas (Micrometer) por status.
