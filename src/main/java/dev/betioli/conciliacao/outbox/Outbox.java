package dev.betioli.conciliacao.outbox;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import java.util.List;
import java.util.UUID;

/**
 * Outbox transacional: o evento é gravado no banco junto com o dado e enviado ao Kafka depois.
 * Se o Kafka estiver fora, nada se perde: os eventos esperam na tabela até ele voltar.
 */
@Component
public class Outbox {

    private static final Logger log = LoggerFactory.getLogger(Outbox.class);

    private record Pendente(long id, String topico, String chave, String tipo, String conteudo) {
    }

    private final JdbcClient jdbc;
    private final ObjectMapper json;
    private final KafkaTemplate<Object, Object> kafka;

    public Outbox(JdbcClient jdbc, ObjectMapper json, KafkaTemplate<Object, Object> kafka) {
        this.jdbc = jdbc;
        this.json = json;
        this.kafka = kafka;
    }

    /** Chamar dentro da transação que grava o dado, para os dois existirem ou nenhum. */
    public void registrar(String topico, UUID chave, Object evento) {
        try {
            jdbc.sql("INSERT INTO outbox (topico, chave, tipo, conteudo) VALUES (?, ?, ?, ?)")
                    .params(topico, chave.toString(), evento.getClass().getName(), json.writeValueAsString(evento))
                    .update();
        } catch (JsonProcessingException e) {
            throw new IllegalStateException(e);
        }
    }

    /**
     * Envia em ordem e só apaga depois da confirmação do Kafka. Se cair entre o envio e o commit, o evento
     * é enviado de novo: a entrega é "pelo menos uma vez", e quem consome já ignora repetidos.
     * O FOR UPDATE faz uma segunda instância da aplicação esperar em vez de publicar fora de ordem.
     */
    @Transactional
    @Scheduled(fixedDelayString = "${outbox.intervalo-ms:200}")
    public void publicarPendentes() throws Exception {
        List<Pendente> pendentes = jdbc
                .sql("SELECT id, topico, chave, tipo, conteudo FROM outbox ORDER BY id LIMIT 100 FOR UPDATE")
                .query(Pendente.class).list();
        for (Pendente p : pendentes) {
            Object evento = json.readValue(p.conteudo(), Class.forName(p.tipo()));
            try {
                kafka.send(p.topico(), p.chave(), evento).get();
            } catch (Exception e) {
                log.warn("Kafka indisponível, evento {} continua na outbox: {}", p.id(), e.getMessage());
                return;     // confirma os que já foram; o resto fica para a próxima rodada
            }
            jdbc.sql("DELETE FROM outbox WHERE id = ?").param(p.id()).update();
        }
    }
}
