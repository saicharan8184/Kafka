package com.kafka.consumer;

import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

import java.util.function.Consumer;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.core.KafkaTemplate;

@Service
public class ConsumerService {

    @Autowired
    private KafkaTemplate<String, String> kafkaTemplate;

    @KafkaListener(topics = "test-topic", groupId = "test-group")
    public void consumeTestTopic(String location) {
        System.out.println(location);
    }

    @KafkaListener(topics = "release-commands", groupId = "test-saga")
    public void consumeReleaseCommands(ConsumerRecord<String, String> record) {
        System.out.println("Consumer received command: " + record.value() + " for product id: " + record.key());
        String command = record.value();
        String productId = record.key();

        if(command.equals("start_release")) {
            System.out.println("Starting release process for product id: " + productId);
            registerProduct(productId);
        } else if(command.equals("archive_product")) {
            System.out.println("Archiving product id: " + productId);
            archiveProduct(productId);
        } else if(command.equals("release_product")) {
            System.out.println("Releasing product id: " + productId);
            releaseProduct(productId);
        } else if(command.equals("undo_register")) {
            System.out.println("Undoing registration for product id: " + productId);
        } else if(command.equals("undo_archive")) {
            System.out.println("Undoing archiving for product id: " + productId);
        }
    }

    public void registerProduct(String productId) {
        System.out.println("Registering product id: " + productId);
        if(productId.equals("fail_register")) {
            kafkaTemplate.send("release-events", productId, "register_failed");
        } else {
            kafkaTemplate.send("release-events", productId, "register_success");
        }
    }

    public void archiveProduct(String productId) {
        System.out.println("Archiving product id: " + productId);
        if(productId.equals("fail_archive")) {
            kafkaTemplate.send("release-events", productId, "archive_failed");
        } else {
            kafkaTemplate.send("release-events", productId, "archive_success");
        }
    }

    public void releaseProduct(String productId) {
        System.out.println("Releasing product id: " + productId);
        if(productId.equals("fail_release")) {
            kafkaTemplate.send("release-events", productId, "release_failed");
        } else {
            kafkaTemplate.send("release-events", productId, "release_success");
        }
    }
}