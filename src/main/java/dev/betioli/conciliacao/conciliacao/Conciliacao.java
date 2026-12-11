package dev.betioli.conciliacao.conciliacao;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import jakarta.persistence.Version;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

/**
 * Estado da conciliação de um pedido. Os eventos podem chegar em qualquer ordem (o pagamento
 * antes do pedido, por exemplo), então cada lado é registrado separadamente e o status é recalculado.
 */
@Entity
@Table(name = "conciliacao")
public class Conciliacao {

    @Id
    private UUID pedidoId;

    @Column(precision = 14, scale = 2)
    private BigDecimal valorPedido;

    @Column(nullable = false, precision = 14, scale = 2)
    private BigDecimal valorPago = BigDecimal.ZERO;

    @Column(nullable = false)
    private int pagamentos;

    @Enumerated(EnumType.STRING)
    @Column(nullable = false, length = 30)
    private StatusConciliacao status;

    @Column(precision = 14, scale = 2)
    private BigDecimal diferenca;

    @Column(nullable = false)
    private Instant atualizadoEm;

    @Version
    private long versao;

    protected Conciliacao() {
    }

    public Conciliacao(UUID pedidoId) {
        this.pedidoId = pedidoId;
        recalcular();
    }

    public void registrarPedido(BigDecimal valor) {
        this.valorPedido = valor;
        recalcular();
    }

    public void registrarPagamento(BigDecimal valor) {
        if (valor == null || valor.signum() <= 0) {
            throw new IllegalArgumentException("valor de pagamento inválido: " + valor);
        }
        this.valorPago = this.valorPago.add(valor);
        this.pagamentos++;
        recalcular();
    }

    private void recalcular() {
        this.atualizadoEm = Instant.now();
        if (valorPedido == null) {
            status = pagamentos > 0 ? StatusConciliacao.PAGAMENTO_SEM_PEDIDO : StatusConciliacao.AGUARDANDO_PAGAMENTO;
            diferenca = null;
            return;
        }
        diferenca = valorPago.subtract(valorPedido);
        int cmp = diferenca.signum();
        if (pagamentos == 0) {
            status = StatusConciliacao.AGUARDANDO_PAGAMENTO;
        } else if (cmp == 0) {
            status = StatusConciliacao.CONCILIADO;
        } else if (cmp < 0) {
            status = StatusConciliacao.PAGAMENTO_PARCIAL;
        } else {
            status = StatusConciliacao.DIVERGENTE;
        }
    }

    public UUID getPedidoId() {
        return pedidoId;
    }

    public BigDecimal getValorPedido() {
        return valorPedido;
    }

    public BigDecimal getValorPago() {
        return valorPago;
    }

    public int getPagamentos() {
        return pagamentos;
    }

    public StatusConciliacao getStatus() {
        return status;
    }

    public BigDecimal getDiferenca() {
        return diferenca;
    }

    public Instant getAtualizadoEm() {
        return atualizadoEm;
    }
}
