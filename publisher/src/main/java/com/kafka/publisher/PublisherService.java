package com.kafka.publisher;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

@Service
public class PublisherService {
   
    @Autowired
    private KafkaTemplate<String, String> kafkaTemplate;

    public boolean publishMessage(String topic, String message) {
        kafkaTemplate.send("test-topic", message);
        return true;
    }

    public boolean publishMessageSaga(String topic, String key, String message) {
        kafkaTemplate.send(topic, key, message);
        return true;
    }
}
