package com.kafka.publisher;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

@Configuration
public class KafkaProdcuerConfig {
    
    @Bean
    public NewTopic topic1() {
        return TopicBuilder.name("test-topic")
                .build();
    }

    @Bean
    public NewTopic topic2() {
        return TopicBuilder.name("release-commands")
                .build();
    }

}
