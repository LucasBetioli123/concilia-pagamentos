package dev.betioli.conciliacao.pagamento;

import dev.betioli.conciliacao.config.KafkaConfig;
import dev.betioli.conciliacao.evento.Eventos.PagamentoConfirmado;
import jakarta.validation.Valid;
import jakarta.validation.constraints.DecimalMin;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import org.springframework.http.ResponseEntity;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.Map;
import java.util.UUID;

/**
 * Simula o webhook do gateway de pagamento: recebe a confirmação e publica o evento.
 * O gateway pode reenviar o mesmo pagamento; quem consome precisa ser idempotente.
 */
@RestController
@RequestMapping("/pagamentos")
public class PagamentoController {

    public record ConfirmarPagamento(@NotBlank String pagamentoId, @NotNull UUID pedidoId,
                                     @NotNull @DecimalMin("0.01") BigDecimal valor, UUID eventoId) {
    }

    private final KafkaTemplate<Object, Object> kafka;

    public PagamentoController(KafkaTemplate<Object, Object> kafka) {
        this.kafka = kafka;
    }

    @PostMapping
    public ResponseEntity<Map<String, Object>> confirmar(@Valid @RequestBody ConfirmarPagamento body) {
        UUID eventoId = body.eventoId() != null ? body.eventoId() : UUID.randomUUID();
        var evento = new PagamentoConfirmado(eventoId, body.pagamentoId(), body.pedidoId(), body.valor(), Instant.now());
        kafka.send(KafkaConfig.PAGAMENTOS_CONFIRMADOS, body.pedidoId().toString(), evento).join();
        return ResponseEntity.accepted().body(Map.of("eventoId", eventoId));
    }
}
