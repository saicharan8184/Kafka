package com.kafka.publisher;

import org.springframework.stereotype.Component;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;

@Component
public class SagaReleaseOrchestrator {

    @Autowired
    private KafkaTemplate<String, String> kafkaTemplate;
    
    @KafkaListener(topics = "release-events", groupId = "saga-orchestrator")
    public void handleReleaseEvents(ConsumerRecord<String, String> record) {
        System.out.println("Saga Orchestrator received event: " + record.value() + " for product id: " + record.key());
        if(record.value().contains("register_success")) {
            System.out.println("Saga Orchestrator: Product registration succeeded for product id: " + record.key());
            System.out.println("Saga Orchestrator: Proceeding to archive product id: " + record.key());
            kafkaTemplate.send("release-commands", record.key(), "archive_product");
        } else if(record.value().contains("register_failed")){
            System.out.println("Saga Orchestrator: Product registration failed for product id: " + record.key() + ". Compensating transaction if needed.");
        }

        if(record.value().contains("archive_success")) {
            System.out.println("Saga Orchestrator: Product archiving succeeded for product id: " + record.key());
            System.out.println("Saga Orchestrator: Proceeding to release product id: " + record.key());
            kafkaTemplate.send("release-commands", record.key(), "release_product");
        } else if(record.value().contains("archive_failed")) {
            System.out.println("Saga Orchestrator: Product archiving failed for product id: " + record.key() + ". Compensating transaction if needed.");
            System.out.println("Undoing registration for product id: " + record.key());
            kafkaTemplate.send("release-commands", record.key(), "undo_register");
        }

        if(record.value().contains("release_success")) {
            System.out.println("Saga Orchestrator: Product release succeeded for product id: " + record.key());
            System.out.println("Saga Orchestrator: Saga completed successfully for product id: " + record.key());
        } else if(record.value().contains("release_failed")) {
            System.out.println("Saga Orchestrator: Product release failed for product id: " + record.key() + ". Compensating transaction.");
            System.out.println("Undoing archiving for product id: " + record.key());
            kafkaTemplate.send("release-commands", record.key(), "undo_archive");
            kafkaTemplate.send("release-commands", record.key(), "undo_register");
        }

    }
}
