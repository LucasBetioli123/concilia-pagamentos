package dev.betioli.conciliacao.pedido;

import dev.betioli.conciliacao.config.KafkaConfig;
import dev.betioli.conciliacao.evento.Eventos.PedidoCriado;
import dev.betioli.conciliacao.outbox.Outbox;
import jakarta.validation.Valid;
import jakarta.validation.constraints.DecimalMin;
import jakarta.validation.constraints.Digits;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Size;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.math.BigDecimal;
import java.util.UUID;

@RestController
@RequestMapping("/pedidos")
public class PedidoController {

    public record CriarPedido(@NotBlank @Size(max = 80) String clienteId,
                              @NotNull @DecimalMin("0.01") @Digits(integer = 12, fraction = 2) BigDecimal valor) {
    }

    private final PedidoRepository pedidos;
    private final Outbox outbox;
    private final TransactionTemplate tx;

    public PedidoController(PedidoRepository pedidos, Outbox outbox, TransactionTemplate tx) {
        this.pedidos = pedidos;
        this.outbox = outbox;
        this.tx = tx;
    }

    /** Pedido e evento são gravados na mesma transação; a outbox cuida do envio ao Kafka. */
    @PostMapping
    public ResponseEntity<Pedido> criar(@Valid @RequestBody CriarPedido body) {
        Pedido pedido = tx.execute(s -> {
            Pedido p = pedidos.save(new Pedido(body.clienteId(), body.valor()));
            outbox.registrar(KafkaConfig.PEDIDOS_CRIADOS, p.getId(),
                    new PedidoCriado(UUID.randomUUID(), p.getId(), p.getClienteId(), p.getValor(), p.getCriadoEm()));
            return p;
        });
        return ResponseEntity.status(HttpStatus.CREATED).body(pedido);
    }

    @GetMapping("/{id}")
    public ResponseEntity<Pedido> buscar(@PathVariable UUID id) {
        return ResponseEntity.of(pedidos.findById(id));
    }
}
