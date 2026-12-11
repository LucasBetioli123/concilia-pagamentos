package dev.betioli.conciliacao.conciliacao;

import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ConciliacaoTest {

    private final Conciliacao c = new Conciliacao(UUID.randomUUID());

    @Test
    void pedidoSemPagamentoFicaAguardando() {
        c.registrarPedido(new BigDecimal("100.00"));
        assertThat(c.getStatus()).isEqualTo(StatusConciliacao.AGUARDANDO_PAGAMENTO);
    }

    @Test
    void pagamentoIgualConcilia() {
        c.registrarPedido(new BigDecimal("100.00"));
        c.registrarPagamento(new BigDecimal("100.00"));
        assertThat(c.getStatus()).isEqualTo(StatusConciliacao.CONCILIADO);
        assertThat(c.getDiferenca()).isEqualByComparingTo("0");
    }

    @Test
    void pagamentoParcialDepoisCompletado() {
        c.registrarPedido(new BigDecimal("100.00"));
        c.registrarPagamento(new BigDecimal("40.00"));
        assertThat(c.getStatus()).isEqualTo(StatusConciliacao.PAGAMENTO_PARCIAL);
        assertThat(c.getDiferenca()).isEqualByComparingTo("-60");
        c.registrarPagamento(new BigDecimal("60.00"));
        assertThat(c.getStatus()).isEqualTo(StatusConciliacao.CONCILIADO);
    }

    @Test
    void pagoAMaisEhDivergente() {
        c.registrarPedido(new BigDecimal("100.00"));
        c.registrarPagamento(new BigDecimal("100.00"));
        c.registrarPagamento(new BigDecimal("100.00"));
        assertThat(c.getStatus()).isEqualTo(StatusConciliacao.DIVERGENTE);
        assertThat(c.getDiferenca()).isEqualByComparingTo("100");
    }

    @Test
    void pagamentoAntesDoPedidoEDepoisConcilia() {
        c.registrarPagamento(new BigDecimal("50.00"));
        assertThat(c.getStatus()).isEqualTo(StatusConciliacao.PAGAMENTO_SEM_PEDIDO);
        c.registrarPedido(new BigDecimal("50.00"));
        assertThat(c.getStatus()).isEqualTo(StatusConciliacao.CONCILIADO);
    }

    @Test
    void valorInvalidoEhRejeitado() {
        assertThatThrownBy(() -> c.registrarPagamento(BigDecimal.ZERO)).isInstanceOf(IllegalArgumentException.class);
    }
}
