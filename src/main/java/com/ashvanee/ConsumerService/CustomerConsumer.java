package com.ashvanee.ConsumerService;


import com.ashvanee.ConsumerService.dto.CustomerEvent;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

@Slf4j
@Service
public class CustomerConsumer {

    @KafkaListener(topics = "customer-topic", groupId = "consumer-service-group")
    public void consume(CustomerEvent event) {
        log.info("Received event: {}", event);

        switch (event.getAction()) {
            case "CREATE" -> log.info("Sending welcome notification to {}", event.getCustomerName());
            case "UPDATE" -> log.info("Sending update notification to {}", event.getCustomerName());
            case "DELETE" -> log.info("Sending goodbye notification to {}", event.getCustomerName());
            default -> log.warn("Unknown action: {}", event.getAction());
        }
    }
}