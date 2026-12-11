CREATE TABLE pedido (
    id          UUID PRIMARY KEY,
    cliente_id  VARCHAR(80)    NOT NULL,
    valor       NUMERIC(14, 2) NOT NULL CHECK (valor > 0),
    criado_em   TIMESTAMPTZ    NOT NULL
);

CREATE TABLE conciliacao (
    pedido_id      UUID PRIMARY KEY,
    valor_pedido   NUMERIC(14, 2),
    valor_pago     NUMERIC(14, 2) NOT NULL DEFAULT 0,
    pagamentos     INTEGER        NOT NULL DEFAULT 0,
    status         VARCHAR(30)    NOT NULL,
    diferenca      NUMERIC(14, 2),
    atualizado_em  TIMESTAMPTZ    NOT NULL,
    versao         BIGINT         NOT NULL DEFAULT 0
);

CREATE INDEX idx_conciliacao_status ON conciliacao (status, atualizado_em DESC);

CREATE TABLE evento_processado (
    evento_id      UUID PRIMARY KEY,
    tipo           VARCHAR(40) NOT NULL,
    processado_em  TIMESTAMPTZ NOT NULL
);
