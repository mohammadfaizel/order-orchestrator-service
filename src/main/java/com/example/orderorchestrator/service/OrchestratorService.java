package com.example.orderorchestrator.service;

import com.example.orderorchestrator.model.InventoryReserveRequestedEvent;
import com.example.orderorchestrator.model.OrderCancelledEvent;
import com.example.orderorchestrator.model.PaymentProcessedEvent;
import com.example.orderorchestrator.model.SagaState;
import com.example.orderorchestrator.repository.SagaStateRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import java.util.List;
import java.util.Optional;

@Slf4j
@Service
@RequiredArgsConstructor
public class OrchestratorService {

    private final SagaStateRepository sagaStateRepository;
    private final KafkaTemplate<String, Object> kafkaTemplate;

    private static final String INVENTORY_RESERVE_TOPIC = "inventory-reserve-requested";
    private static final String ORDER_CANCELLED_TOPIC = "order-cancelled";

    /** PaymentProcessedEvent listener */
    @KafkaListener(topics = "payment-processed", groupId = "order-orchestrator-group")
    public void handlePaymentProcessed(PaymentProcessedEvent event) {
        log.info("Received PaymentProcessedEvent: {}", event);

        Optional<SagaState> optionalSaga = sagaStateRepository.findByOrderId(event.getOrderId());
        if (optionalSaga.isEmpty()) {
            log.error("Saga not found for orderId: {}", event.getOrderId());
            return;
        }

        SagaState saga = optionalSaga.get();

        if (event.isSuccess()) {
        	// Payment succeeded → request inventory reserve
        	saga.setStatus("PAYMENT_COMPLETED");
        	sagaStateRepository.save(saga);

        	log.info("Payment succeeded, emitting InventoryReserveRequestedEvent for orderId: {}", saga.getOrderId());

        	// Map SagaState.OrderItem → InventoryReserveRequestedEvent.Item
        	List<InventoryReserveRequestedEvent.Item> inventoryItems = saga.getItems().stream()
        	        .map(i -> new InventoryReserveRequestedEvent.Item(i.getSku(), i.getQty()))
        	        .toList();

        	InventoryReserveRequestedEvent inventoryEvent = new InventoryReserveRequestedEvent(
        	        saga.getOrderId(),
        	        inventoryItems
        	);
        	kafkaTemplate.send(INVENTORY_RESERVE_TOPIC, inventoryEvent);

        } else {
            // Payment failed → cancel order
            saga.setStatus("CANCELLED");
            sagaStateRepository.save(saga);

            log.info("Payment failed, emitting OrderCancelledEvent for orderId: {}", saga.getOrderId());
            OrderCancelledEvent cancelledEvent = new OrderCancelledEvent(saga.getOrderId());
            kafkaTemplate.send(ORDER_CANCELLED_TOPIC, cancelledEvent);
        }
    }

    /** InventoryReserveRequestedEvent listener */
    @KafkaListener(topics = INVENTORY_RESERVE_TOPIC, groupId = "order-orchestrator-group")
    public void handleInventoryReserve(InventoryReserveRequestedEvent event) {
        log.info("Received InventoryReserveRequestedEvent: {}", event);

        Optional<SagaState> optionalSaga = sagaStateRepository.findByOrderId(event.getOrderId());
        if (optionalSaga.isEmpty()) {
            log.error("Saga not found for orderId: {}", event.getOrderId());
            return;
        }

        SagaState saga = optionalSaga.get();

        // Simulate inventory reservation
        boolean reserved = true; // set to false to simulate failure

        if (reserved) {
            saga.setStatus("INVENTORY_RESERVED");
            sagaStateRepository.save(saga);
            log.info("Inventory reserved for orderId: {}", saga.getOrderId());
        } else {
            saga.setStatus("CANCELLED");
            sagaStateRepository.save(saga);

            log.info("Inventory reservation failed, emitting OrderCancelledEvent for orderId: {}", saga.getOrderId());
            OrderCancelledEvent cancelledEvent = new OrderCancelledEvent(saga.getOrderId());
            kafkaTemplate.send(ORDER_CANCELLED_TOPIC, cancelledEvent);
        }
    }
}
