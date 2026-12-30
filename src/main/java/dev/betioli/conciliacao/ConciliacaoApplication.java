package dev.betioli.conciliacao;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.scheduling.annotation.EnableScheduling;

@EnableScheduling
@SpringBootApplication
public class ConciliacaoApplication {

    public static void main(String[] args) {
        SpringApplication.run(ConciliacaoApplication.class, args);
    }
}
