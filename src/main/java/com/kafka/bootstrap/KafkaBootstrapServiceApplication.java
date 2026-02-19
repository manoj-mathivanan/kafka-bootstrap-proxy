package com.kafka.bootstrap;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

@SpringBootApplication
public class KafkaBootstrapServiceApplication {

    public static void main(String[] args) {
        // Disable banner for cleaner output
        SpringApplication app = new SpringApplication(KafkaBootstrapServiceApplication.class);
        app.setBannerMode(org.springframework.boot.Banner.Mode.OFF);
        app.run(args);
    }
}
