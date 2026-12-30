# Concilia

[![ci](https://github.com/LucasBetioli123/concilia-pagamentos/actions/workflows/ci.yml/badge.svg)](https://github.com/LucasBetioli123/concilia-pagamentos/actions/workflows/ci.yml)

**Compara o que foi pedido com o que foi pago e mostra na hora o que não bate.** Serviço em Java 21 e Spring Boot com
eventos no Kafka, feito para continuar certo quando o gateway repete um aviso ou o Kafka sai do ar.

**[Abrir a demonstração](https://lucasbetioli123.github.io/concilia-pagamentos/)** e cobrar um cliente duas vezes, sem instalar nada. No navegador, um script com as mesmas
regras faz o papel do serviço e do Kafka.

[![Tela do Concilia: cada pedido com duas barras, a do valor pedido e a do valor pago; em vermelho, o que foi cobrado a mais](docs/tela.png)](https://lucasbetioli123.github.io/concilia-pagamentos/)

| O que acontece | O que o serviço faz |
|---|---|
| O gateway manda o mesmo pagamento duas vezes | conta uma vez só |
| O cliente é cobrado duas vezes | marca `DIVERGENTE`, com a diferença, para o financeiro ver |
| O pagamento chega e o pedido não existe | marca `PAGAMENTO_SEM_PEDIDO` e recalcula se o pedido chegar depois |
| O Kafka cai no meio de um pedido | o pedido é aceito e conciliado quando o Kafka volta |
| Chega uma mensagem que nem dá para ler | vai para uma fila separada e não trava as outras |

Cada linha da tabela tem um teste de integração com **PostgreSQL e Kafka de verdade**, que roda a cada push. No teste da
queda, o contêiner do Kafka é congelado enquanto o pedido entra. Só o recálculo quando o pedido chega depois do
pagamento é testado nas regras, sem o Kafka.

**Stack:** Java 21, Spring Boot 3.4, Spring Data JPA, Flyway, PostgreSQL 16, Apache Kafka (KRaft), JUnit 5,
Testcontainers, Docker Compose, GitHub Actions.

```mermaid
flowchart LR
    C[Cliente] -- POST /pedidos --> API
    G[Gateway de pagamento] -- POST /pagamentos --> API
    API -- "pedido + evento,<br/>mesma transação" --> DB[(PostgreSQL)]
    DB -- outbox --> K[(Kafka)]
    K --> CS[ConciliacaoService]
    CS --> DB
    CS -. falha definitiva .-> DLT[tópicos -dlt]
    F[Financeiro] -- GET /conciliacoes?status=DIVERGENTE --> API
```

## Regras de status

| Situação | Status |
|---|---|
| Pedido criado, nada pago | `AGUARDANDO_PAGAMENTO` |
| Soma dos pagamentos = valor do pedido | `CONCILIADO` |
| Pago menos que o pedido | `PAGAMENTO_PARCIAL` |
| Pago mais que o pedido (ex.: cobrança em duplicidade) | `DIVERGENTE` |
| Pagamento chegou e o pedido ainda não (ou não existe) | `PAGAMENTO_SEM_PEDIDO` |

## Como funciona por dentro

- **Outbox transacional.** Gravar o pedido e depois publicar no Kafka tem um buraco: se o Kafka cair entre os dois
  passos, o pedido existe e ninguém fica sabendo. Aqui o evento é gravado na tabela `outbox` na mesma transação do
  pedido, e um processo separado envia ao Kafka e só apaga depois da confirmação.
- **Idempotência.** A outbox e o gateway podem entregar a mesma mensagem mais de uma vez. O `eventoId` do pagamento é
  derivado do `pagamentoId`, então o reenvio gera o mesmo evento. O id é gravado em `evento_processado` na mesma
  transação que altera a conciliação; se já existe, o evento é ignorado. Dois pagamentos *diferentes* do mesmo valor
  continuam contando duas vezes, e é isso que gera `DIVERGENTE`.
- **Ordem.** A chave das mensagens é o id do pedido, então eventos do mesmo pedido ficam na mesma partição de cada
  tópico. Entre os dois tópicos não há ordem, por isso existe `PAGAMENTO_SEM_PEDIDO` e o status é recalculado a cada evento.
- **Concorrência.** A primeira versão perdia eventos, e um teste de integração pegou: pedido e pagamento eram
  consumidos em threads diferentes ao mesmo tempo, os dois faziam `findById` sem achar nada, criavam a linha e o
  segundo `save` apagava o primeiro. Agora a linha é criada com `INSERT ... ON CONFLICT DO NOTHING` e lida com
  `SELECT ... FOR UPDATE`.
- **Mensagens com erro.** `DefaultErrorHandler` tenta 3 vezes com intervalo de 500 ms; mensagem que nem pode ser
  desserializada vai direto para `<tópico>-dlt`, sem travar a partição.
- **Schema** versionado com Flyway, e o Hibernate só valida (`ddl-auto: validate`).

## Rodar

```bash
docker compose --profile app up --build     # Postgres + Kafka + aplicação, só precisa de Docker
```

Abra <http://localhost:8080>. Os botões da tela fazem o papel do gateway: **Pagar**, **Cobrar de novo** (outro
pagamento, vira diferença) e **Reenviar** (o mesmo aviso outra vez, não muda nada). Para ver a queda do Kafka, rode
`docker compose pause kafka`, crie um pedido e depois `docker compose unpause kafka`.

Com Java 21 e Maven: `docker compose up -d` e `mvn spring-boot:run`. Pela API:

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

- `ConciliacaoTest`: 6 testes das regras de status, sem Spring.
- `ConciliacaoIntegrationTest`: 7 testes com a aplicação inteira: conciliação simples, pagamento reenviado, cobrança em
  duplicidade, pagamento sem pedido, Kafka fora do ar, valor inválido e mensagem ilegível indo para a DLT.

## Limites conhecidos

- A API não tem autenticação, e o webhook não confere assinatura do gateway.
- `POST /pedidos` não tem chave de idempotência: se o cliente repetir a chamada, cria outro pedido.
- `evento_processado` só cresce; em produção precisaria de limpeza por data.
- Falta um job que avise sobre `PAGAMENTO_SEM_PEDIDO` antigos.
