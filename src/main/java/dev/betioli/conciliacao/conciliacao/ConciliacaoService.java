package dev.betioli.conciliacao.conciliacao;

import dev.betioli.conciliacao.config.KafkaConfig;
import dev.betioli.conciliacao.evento.Eventos.PagamentoConfirmado;
import dev.betioli.conciliacao.evento.Eventos.PedidoCriado;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.math.BigDecimal;
import java.util.UUID;

/**
 * Consome os dois tópicos e mantém a conciliação de cada pedido.
 *
 * <ul>
 *   <li>Idempotência: cada evento é aplicado uma vez só (tabela evento_processado, na mesma transação).</li>
 *   <li>Ordem: as mensagens usam o id do pedido como chave, então eventos do mesmo pedido caem na mesma
 *   partição de cada tópico. Entre tópicos não há ordem garantida, por isso existe PAGAMENTO_SEM_PEDIDO.</li>
 *   <li>Concorrência: pedido e pagamento são consumidos por threads diferentes e podem chegar juntos.
 *   A linha é criada com INSERT ... ON CONFLICT DO NOTHING e lida com SELECT ... FOR UPDATE, então os
 *   eventos de um mesmo pedido são aplicados em série. Um teste de integração pegou essa corrida.</li>
 * </ul>
 */
@Service
public class ConciliacaoService {

    private static final Logger log = LoggerFactory.getLogger(ConciliacaoService.class);

    private final ConciliacaoRepository conciliacoes;
    private final EventoProcessadoRepository processados;

    public ConciliacaoService(ConciliacaoRepository conciliacoes, EventoProcessadoRepository processados) {
        this.conciliacoes = conciliacoes;
        this.processados = processados;
    }

    @Transactional
    @KafkaListener(topics = KafkaConfig.PEDIDOS_CRIADOS, groupId = "conciliacao")
    public void onPedidoCriado(PedidoCriado evento) {
        aplicar(evento.eventoId(), "PEDIDO_CRIADO", evento.pedidoId(), c -> c.registrarPedido(evento.valor()));
    }

    @Transactional
    @KafkaListener(topics = KafkaConfig.PAGAMENTOS_CONFIRMADOS, groupId = "conciliacao")
    public void onPagamentoConfirmado(PagamentoConfirmado evento) {
        aplicar(evento.eventoId(), "PAGAMENTO_CONFIRMADO", evento.pedidoId(),
                c -> c.registrarPagamento(evento.valor()));
    }

    private void aplicar(UUID eventoId, String tipo, UUID pedidoId, java.util.function.Consumer<Conciliacao> mudanca) {
        if (eventoId == null || pedidoId == null) {
            throw new IllegalArgumentException("evento sem eventoId ou pedidoId");
        }
        if (processados.existsById(eventoId)) {
            log.info("evento {} ({}) já processado, ignorando", eventoId, tipo);
            return;
        }
        conciliacoes.criarSeNaoExiste(pedidoId);
        Conciliacao c = conciliacoes.travarParaAtualizar(pedidoId).orElseThrow();
        mudanca.accept(c);
        processados.save(new EventoProcessado(eventoId, tipo));
        log.info("pedido {}: {} -> {} (pago {} de {})", pedidoId, tipo, c.getStatus(), c.getValorPago(),
                c.getValorPedido() == null ? BigDecimal.ZERO : c.getValorPedido());
    }
}
