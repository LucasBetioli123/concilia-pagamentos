package dev.betioli.conciliacao.pedido;

import dev.betioli.conciliacao.config.KafkaConfig;
import dev.betioli.conciliacao.evento.Eventos.PedidoCriado;
import jakarta.validation.Valid;
import jakarta.validation.constraints.DecimalMin;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.kafka.core.KafkaTemplate;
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

    public record CriarPedido(@NotBlank String clienteId, @NotNull @DecimalMin("0.01") BigDecimal valor) {
    }

    private final PedidoRepository pedidos;
    private final KafkaTemplate<Object, Object> kafka;
    private final TransactionTemplate tx;

    public PedidoController(PedidoRepository pedidos, KafkaTemplate<Object, Object> kafka, TransactionTemplate tx) {
        this.pedidos = pedidos;
        this.kafka = kafka;
        this.tx = tx;
    }

    /**
     * Grava o pedido e só depois publica o evento. Se a publicação falhar, o pedido existe mas o
     * evento não: o próximo passo natural é um outbox transacional (ver README).
     */
    @PostMapping
    public ResponseEntity<Pedido> criar(@Valid @RequestBody CriarPedido body) {
        Pedido pedido = tx.execute(s -> pedidos.save(new Pedido(body.clienteId(), body.valor())));
        var evento = new PedidoCriado(UUID.randomUUID(), pedido.getId(), pedido.getClienteId(), pedido.getValor(),
                pedido.getCriadoEm());
        kafka.send(KafkaConfig.PEDIDOS_CRIADOS, pedido.getId().toString(), evento).join();
        return ResponseEntity.status(HttpStatus.CREATED).body(pedido);
    }

    @GetMapping("/{id}")
    public ResponseEntity<Pedido> buscar(@PathVariable UUID id) {
        return ResponseEntity.of(pedidos.findById(id));
    }
}
