package dev.betioli.conciliacao.config;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaOperations;
import org.springframework.kafka.listener.CommonErrorHandler;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.support.serializer.DeserializationException;
import org.springframework.util.backoff.FixedBackOff;

@Configuration
public class KafkaConfig {

    public static final String PEDIDOS_CRIADOS = "pedidos.criados";
    public static final String PAGAMENTOS_CONFIRMADOS = "pagamentos.confirmados";

    @Bean
    NewTopic pedidosCriados() {
        return TopicBuilder.name(PEDIDOS_CRIADOS).partitions(3).replicas(1).build();
    }

    @Bean
    NewTopic pagamentosConfirmados() {
        return TopicBuilder.name(PAGAMENTOS_CONFIRMADOS).partitions(3).replicas(1).build();
    }

    /** Dead letter topics com o mesmo número de partições: a mensagem vai para a mesma partição de origem. */
    @Bean
    NewTopic pedidosCriadosDlt() {
        return TopicBuilder.name(PEDIDOS_CRIADOS + "-dlt").partitions(3).replicas(1).build();
    }

    @Bean
    NewTopic pagamentosConfirmadosDlt() {
        return TopicBuilder.name(PAGAMENTOS_CONFIRMADOS + "-dlt").partitions(3).replicas(1).build();
    }

    /**
     * Falhas temporárias (ex.: conflito de versão quando pedido e pagamento chegam juntos) são
     * repetidas 3 vezes. Se ainda falhar, ou se a mensagem nem puder ser lida, ela vai para
     * o tópico "<original>-dlt" em vez de travar a partição.
     */
    @Bean
    CommonErrorHandler errorHandler(KafkaOperations<Object, Object> template) {
        var handler = new DefaultErrorHandler(new DeadLetterPublishingRecoverer(template), new FixedBackOff(500L, 3));
        handler.addNotRetryableExceptions(DeserializationException.class, IllegalArgumentException.class);
        return handler;
    }
}
