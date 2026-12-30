package dev.betioli.conciliacao.conciliacao;

import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;
import java.util.UUID;

@RestController
@RequestMapping("/conciliacoes")
public class ConciliacaoController {

    private final ConciliacaoRepository conciliacoes;

    public ConciliacaoController(ConciliacaoRepository conciliacoes) {
        this.conciliacoes = conciliacoes;
    }

    @GetMapping("/{pedidoId}")
    public ResponseEntity<Conciliacao> porPedido(@PathVariable UUID pedidoId) {
        return ResponseEntity.of(conciliacoes.findById(pedidoId));
    }

    /** Ex.: GET /conciliacoes?status=DIVERGENTE para a fila de análise do financeiro. Sem status, as 100 mais recentes. */
    @GetMapping
    public List<Conciliacao> listar(@RequestParam(required = false) StatusConciliacao status) {
        return status == null ? conciliacoes.findTop100ByOrderByAtualizadoEmDesc() : conciliacoes.findByStatusOrderByAtualizadoEmDesc(status);
    }
}
