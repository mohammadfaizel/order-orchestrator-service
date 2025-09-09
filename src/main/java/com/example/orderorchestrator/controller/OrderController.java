package com.example.orderorchestrator.controller;

import com.example.orderorchestrator.repository.*;
import com.example.orderorchestrator.model.PaymentProcessedEvent;
import com.example.orderorchestrator.model.SagaState;
import com.example.orderorchestrator.repository.SagaStateRepository;
import lombok.RequiredArgsConstructor;
import org.springframework.http.ResponseEntity;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/orders")
@RequiredArgsConstructor
public class OrderController {

    private final SagaStateRepository sagaStateRepository;
    private final KafkaTemplate<String, Object> kafkaTemplate;

    private static final String PAYMENT_REQUESTED_TOPIC = "payment-requested";

    @PostMapping("/start")
    public ResponseEntity<String> startOrder(@RequestBody SagaState sagaRequest) {
        // 1. Save initial saga state
        
    		Long id = sagaRequest.getOrderId();
    		
    		//Write code here
    		if(sagaStateRepository.findByOrderId(id).isPresent()) {
    			return ResponseEntity
    	                .badRequest()
    	                .body("Order with orderId " + id + " already exists.");
    		}
    		
    		sagaRequest.setStatus("PENDING");
        SagaState saved = sagaStateRepository.save(sagaRequest);

        // 2. Publish event to Kafka
        kafkaTemplate.send(PAYMENT_REQUESTED_TOPIC, saved);

        return ResponseEntity.ok("Saga started for orderId: " + saved.getOrderId());
    }
    
    
    @PostMapping("/simulate-payment")
    public ResponseEntity<String> simulatePayment(@RequestBody PaymentProcessedEvent event) {
        kafkaTemplate.send("payment-processed", event);
        return ResponseEntity.ok("PaymentProcessedEvent sent for orderId: " + event.getOrderId());
    }

    
}
