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
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;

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

    private void pagar(UUID pedidoId, String valor, String pagamentoId) {
        var body = Map.of("pagamentoId", pagamentoId, "pedidoId", pedidoId, "valor", valor);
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
        pagar(pedido, "250.00", "pg-1");
        Conciliacao c = aguardarStatus(pedido, StatusConciliacao.CONCILIADO);
        assertThat(c.getPagamentos()).isEqualTo(1);
        assertThat(http.getForObject("/conciliacoes", String.class)).contains(pedido.toString());
        assertThat(http.getForObject("/conciliacoes?status=DIVERGENTE", String.class)).doesNotContain(pedido.toString());
    }

    @Test
    void pagamentoReenviadoPeloGatewayContaUmaVezSo() throws Exception {
        UUID pedido = criarPedido("80.00");
        pagar(pedido, "80.00", "pg-2");
        pagar(pedido, "80.00", "pg-2");             // o gateway reenviou
        aguardarStatus(pedido, StatusConciliacao.CONCILIADO);
        Thread.sleep(1500);                         // dá tempo do reenvio ser consumido
        Conciliacao c = conciliacoes.findById(pedido).orElseThrow();
        assertThat(c.getStatus()).isEqualTo(StatusConciliacao.CONCILIADO);
        assertThat(c.getPagamentos()).isEqualTo(1);
    }

    @Test
    void cobrancaEmDuplicidadeFicaDivergente() {
        UUID pedido = criarPedido("99.90");
        pagar(pedido, "99.90", "pg-3");
        pagar(pedido, "99.90", "pg-4");       // pagamentos diferentes para o mesmo pedido
        Conciliacao c = aguardarStatus(pedido, StatusConciliacao.DIVERGENTE);
        assertThat(c.getDiferenca()).isEqualByComparingTo("99.90");
    }

    @Test
    void pagamentoSemPedidoEhSinalizado() {
        UUID inexistente = UUID.randomUUID();
        pagar(inexistente, "10.00", "pg-5");
        aguardarStatus(inexistente, StatusConciliacao.PAGAMENTO_SEM_PEDIDO);
    }

    @Test
    void pedidoCriadoComKafkaForaDoArEhConciliadoQuandoEleVolta() {
        var docker = kafka.getDockerClient();
        UUID pedido;
        docker.pauseContainerCmd(kafka.getContainerId()).exec();
        try {
            pedido = assertTimeoutPreemptively(Duration.ofSeconds(5), () -> criarPedido("40.00"));
            pagar(pedido, "40.00", "pg-6");
        } finally {
            docker.unpauseContainerCmd(kafka.getContainerId()).exec();
        }
        await().atMost(Duration.ofSeconds(60)).untilAsserted(() -> assertThat(conciliacoes.findById(pedido)).get()
                .extracting(Conciliacao::getStatus).isEqualTo(StatusConciliacao.CONCILIADO));
    }

    @Test
    void valorComMaisDeDuasCasasEhRecusado() {
        var pedido = Map.of("clienteId", "cli-1", "valor", "10.005");
        assertThat(http.postForEntity("/pedidos", pedido, Map.class).getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
        var pagamento = Map.of("pagamentoId", "pg-7", "pedidoId", UUID.randomUUID(), "valor", "10.005");
        assertThat(http.postForEntity("/pagamentos", pagamento, Map.class).getStatusCode())
                .isEqualTo(HttpStatus.BAD_REQUEST);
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
