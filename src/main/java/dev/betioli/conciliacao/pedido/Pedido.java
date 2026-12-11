package dev.betioli.conciliacao.pedido;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

@Entity
@Table(name = "pedido")
public class Pedido {

    @Id
    private UUID id;

    @Column(nullable = false)
    private String clienteId;

    @Column(nullable = false, precision = 14, scale = 2)
    private BigDecimal valor;

    @Column(nullable = false)
    private Instant criadoEm;

    protected Pedido() {
    }

    public Pedido(String clienteId, BigDecimal valor) {
        if (valor == null || valor.signum() <= 0) {
            throw new IllegalArgumentException("valor do pedido deve ser positivo");
        }
        this.id = UUID.randomUUID();
        this.clienteId = clienteId;
        this.valor = valor;
        this.criadoEm = Instant.now();
    }

    public UUID getId() {
        return id;
    }

    public String getClienteId() {
        return clienteId;
    }

    public BigDecimal getValor() {
        return valor;
    }

    public Instant getCriadoEm() {
        return criadoEm;
    }
}
