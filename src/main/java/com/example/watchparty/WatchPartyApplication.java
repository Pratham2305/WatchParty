package com.example.watchparty;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Bean;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.scheduling.annotation.EnableScheduling;

/**
 * Application entry point; also declares the Kafka topic used for reactions and chat.
 */
@SpringBootApplication
@EnableScheduling
public class WatchPartyApplication {

    public static void main(String[] args) {
        SpringApplication.run(WatchPartyApplication.class, args);
    }

    @Bean
    public NewTopic interactionsTopic() {
        return TopicBuilder.name("wp.interactions").partitions(3).replicas(1).build();
    }
}
