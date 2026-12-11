package dev.betioli.conciliacao.evento;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

/** Contratos dos eventos publicados no Kafka. A chave da mensagem é sempre o id do pedido. */
public final class Eventos {

    private Eventos() {
    }

    public record PedidoCriado(UUID eventoId, UUID pedidoId, String clienteId, BigDecimal valor, Instant criadoEm) {
    }

    public record PagamentoConfirmado(UUID eventoId, String pagamentoId, UUID pedidoId, BigDecimal valor,
                                      Instant pagoEm) {
    }
}
