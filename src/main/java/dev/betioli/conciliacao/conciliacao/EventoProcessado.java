package dev.betioli.conciliacao.conciliacao;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

import java.time.Instant;
import java.util.UUID;

/** Eventos já aplicados. Garante idempotência quando o Kafka ou o gateway reenviam a mesma mensagem. */
@Entity
@Table(name = "evento_processado")
public class EventoProcessado {

    @Id
    private UUID eventoId;

    @Column(nullable = false, length = 40)
    private String tipo;

    @Column(nullable = false)
    private Instant processadoEm;

    protected EventoProcessado() {
    }

    public EventoProcessado(UUID eventoId, String tipo) {
        this.eventoId = eventoId;
        this.tipo = tipo;
        this.processadoEm = Instant.now();
    }

    public UUID getEventoId() {
        return eventoId;
    }
}
