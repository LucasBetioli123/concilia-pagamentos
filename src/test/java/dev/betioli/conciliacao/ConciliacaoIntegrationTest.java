package dev.betioli.conciliacao;

import dev.betioli.conciliacao.conciliacao.Conciliacao;
import dev.betioli.conciliacao.conciliacao.ConciliacaoRepository;
import dev.betioli.conciliacao.conciliacao.StatusConciliacao;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.http.HttpStatus;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

@Testcontainers
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class ConciliacaoIntegrationTest {

    @Container
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16-alpine");

    @Container
    static KafkaContainer kafka = new KafkaContainer("apache/kafka:3.8.1");

    @DynamicPropertySource
    static void props(DynamicPropertyRegistry r) {
        r.add("spring.datasource.url", postgres::getJdbcUrl);
        r.add("spring.datasource.username", postgres::getUsername);
        r.add("spring.datasource.password", postgres::getPassword);
        r.add("spring.kafka.bootstrap-servers", kafka::getBootstrapServers);
    }

    @Autowired
    TestRestTemplate http;

    @Autowired
    ConciliacaoRepository conciliacoes;

    private UUID criarPedido(String valor) {
        var resp = http.postForEntity("/pedidos", Map.of("clienteId", "cli-1", "valor", valor), Map.class);
        assertThat(resp.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        return UUID.fromString((String) resp.getBody().get("id"));
    }

    private void pagar(UUID pedidoId, String valor, String pagamentoId, UUID eventoId) {
        var body = new java.util.HashMap<String, Object>(Map.of("pagamentoId", pagamentoId, "pedidoId", pedidoId,
                "valor", valor));
        if (eventoId != null) {
            body.put("eventoId", eventoId);
        }
        assertThat(http.postForEntity("/pagamentos", body, Map.class).getStatusCode()).isEqualTo(HttpStatus.ACCEPTED);
    }

    private Conciliacao aguardarStatus(UUID pedidoId, StatusConciliacao esperado) {
        await().atMost(Duration.ofSeconds(20)).untilAsserted(() ->
                assertThat(conciliacoes.findById(pedidoId)).get().extracting(Conciliacao::getStatus).isEqualTo(esperado));
        return conciliacoes.findById(pedidoId).orElseThrow();
    }

    @Test
    void pedidoEPagamentoDoMesmoValorConciliam() {
        UUID pedido = criarPedido("250.00");
        pagar(pedido, "250.00", "pg-1", null);
        Conciliacao c = aguardarStatus(pedido, StatusConciliacao.CONCILIADO);
        assertThat(c.getPagamentos()).isEqualTo(1);
    }

    @Test
    void eventoReenviadoEhAplicadoUmaVezSo() throws Exception {
        UUID pedido = criarPedido("80.00");
        UUID evento = UUID.randomUUID();
        pagar(pedido, "80.00", "pg-2", evento);
        pagar(pedido, "80.00", "pg-2", evento);   // o gateway reenviou
        aguardarStatus(pedido, StatusConciliacao.CONCILIADO);
        Thread.sleep(1500);                         // dá tempo do reenvio ser consumido
        Conciliacao c = conciliacoes.findById(pedido).orElseThrow();
        assertThat(c.getStatus()).isEqualTo(StatusConciliacao.CONCILIADO);
        assertThat(c.getPagamentos()).isEqualTo(1);
    }

    @Test
    void cobrancaEmDuplicidadeFicaDivergente() {
        UUID pedido = criarPedido("99.90");
        pagar(pedido, "99.90", "pg-3", null);
        pagar(pedido, "99.90", "pg-4", null);       // pagamentos diferentes para o mesmo pedido
        Conciliacao c = aguardarStatus(pedido, StatusConciliacao.DIVERGENTE);
        assertThat(c.getDiferenca()).isEqualByComparingTo("99.90");
    }

    @Test
    void pagamentoSemPedidoEhSinalizado() {
        UUID inexistente = UUID.randomUUID();
        pagar(inexistente, "10.00", "pg-5", null);
        aguardarStatus(inexistente, StatusConciliacao.PAGAMENTO_SEM_PEDIDO);
    }

    @Test
    void mensagemInvalidaVaiParaDlt() {
        var producerProps = Map.<String, Object>of("bootstrap.servers", kafka.getBootstrapServers(),
                "key.serializer", StringSerializer.class, "value.serializer", StringSerializer.class);
        try (var producer = new KafkaProducer<String, String>(producerProps)) {
            producer.send(new ProducerRecord<>("pagamentos.confirmados", "x", "{isso nao e json")).get();
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
        var consumerProps = Map.<String, Object>of("bootstrap.servers", kafka.getBootstrapServers(),
                ConsumerConfig.GROUP_ID_CONFIG, "teste-dlt", ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest",
                "key.deserializer", StringDeserializer.class, "value.deserializer", StringDeserializer.class);
        try (var consumer = new KafkaConsumer<String, String>(consumerProps)) {
            consumer.subscribe(List.of("pagamentos.confirmados-dlt"));
            await().atMost(Duration.ofSeconds(30)).until(() -> !consumer.poll(Duration.ofMillis(500)).isEmpty());
        }
    }
}
