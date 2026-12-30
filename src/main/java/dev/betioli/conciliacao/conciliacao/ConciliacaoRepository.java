package dev.betioli.conciliacao.conciliacao;

import jakarta.persistence.LockModeType;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Lock;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.util.List;
import java.util.Optional;
import java.util.UUID;

public interface ConciliacaoRepository extends JpaRepository<Conciliacao, UUID> {

    List<Conciliacao> findByStatusOrderByAtualizadoEmDesc(StatusConciliacao status);

    List<Conciliacao> findTop100ByOrderByAtualizadoEmDesc();

    /**
     * Cria a linha do pedido se ainda não existir. Com dois consumidores (pedidos e pagamentos)
     * chegando juntos, um "find, senão new + save" deixava os dois criarem a mesma linha e o
     * segundo sobrescrevia o primeiro. O ON CONFLICT resolve no banco.
     */
    @Modifying
    @Query(value = """
            INSERT INTO conciliacao (pedido_id, valor_pago, pagamentos, status, atualizado_em, versao)
            VALUES (:pedidoId, 0, 0, 'AGUARDANDO_PAGAMENTO', now(), 0)
            ON CONFLICT (pedido_id) DO NOTHING
            """, nativeQuery = true)
    void criarSeNaoExiste(@Param("pedidoId") UUID pedidoId);

    /** SELECT ... FOR UPDATE: eventos do mesmo pedido são aplicados um de cada vez. */
    @Lock(LockModeType.PESSIMISTIC_WRITE)
    @Query("select c from Conciliacao c where c.pedidoId = :pedidoId")
    Optional<Conciliacao> travarParaAtualizar(@Param("pedidoId") UUID pedidoId);
}
