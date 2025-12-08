package com.kafka.publisher;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("publish")
public class PublishController {

    @Autowired
    private PublisherService service;
    
    @PutMapping
    public ResponseEntity<String> publishMessage() throws InterruptedException {

        int count =100;
        while (count >0) {
            service.publishMessage("test-topic", "location coordinates: " + Math.random() + ", " + Math.random());
            Thread.sleep(1000);
            count--;
        }

        return ResponseEntity.status(HttpStatus.OK).body("Message published successfully");
    }

    @PostMapping("/release/{productId}")
    public ResponseEntity<String> publishReleaseCommand(@PathVariable String productId) {

        service.publishMessageSaga("release-commands", productId, "start_release");

        return ResponseEntity.status(HttpStatus.OK).body("Release command published successfully");
    }
}
