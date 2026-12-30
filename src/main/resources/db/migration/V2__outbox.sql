-- Eventos gravados na mesma transação que o dado; o Outbox lê daqui, envia ao Kafka e apaga.
CREATE TABLE outbox (
    id         BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    topico     VARCHAR(100) NOT NULL,
    chave      VARCHAR(80)  NOT NULL,
    tipo       VARCHAR(200) NOT NULL,
    conteudo   TEXT         NOT NULL,
    criado_em  TIMESTAMPTZ  NOT NULL DEFAULT now()
);
