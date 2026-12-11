package dev.betioli.conciliacao.conciliacao;

public enum StatusConciliacao {
    /** Pedido registrado, nenhum pagamento ainda. */
    AGUARDANDO_PAGAMENTO,
    /** Pagamento chegou antes do evento do pedido (ou o pedido não existe). */
    PAGAMENTO_SEM_PEDIDO,
    /** Soma dos pagamentos igual ao valor do pedido. */
    CONCILIADO,
    /** Pago menos que o valor do pedido. */
    PAGAMENTO_PARCIAL,
    /** Pago mais que o valor do pedido: precisa de análise (cobrança em duplicidade, por exemplo). */
    DIVERGENTE
}
