package dev.betioli.conciliacao.pagamento;

import dev.betioli.conciliacao.config.KafkaConfig;
import dev.betioli.conciliacao.evento.Eventos.PagamentoConfirmado;
import dev.betioli.conciliacao.outbox.Outbox;
import jakarta.validation.Valid;
import jakarta.validation.constraints.DecimalMin;
import jakarta.validation.constraints.Digits;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Map;
import java.util.UUID;

/**
 * Simula o webhook do gateway de pagamento: recebe a confirmação e publica o evento.
 * O gateway pode reenviar o mesmo pagamento, então o id do evento vem do id do pagamento:
 * o reenvio gera o mesmo evento, e quem consome o ignora.
 */
@RestController
@RequestMapping("/pagamentos")
public class PagamentoController {

    public record ConfirmarPagamento(@NotBlank String pagamentoId, @NotNull UUID pedidoId,
                                     @NotNull @DecimalMin("0.01") @Digits(integer = 12, fraction = 2)
                                     BigDecimal valor) {
    }

    private final Outbox outbox;

    public PagamentoController(Outbox outbox) {
        this.outbox = outbox;
    }

    @PostMapping
    public ResponseEntity<Map<String, Object>> confirmar(@Valid @RequestBody ConfirmarPagamento body) {
        UUID eventoId = UUID.nameUUIDFromBytes(body.pagamentoId().getBytes(StandardCharsets.UTF_8));
        var evento = new PagamentoConfirmado(eventoId, body.pagamentoId(), body.pedidoId(), body.valor(), Instant.now());
        outbox.registrar(KafkaConfig.PAGAMENTOS_CONFIRMADOS, body.pedidoId(), evento);
        return ResponseEntity.accepted().body(Map.of("eventoId", eventoId));
    }
}
