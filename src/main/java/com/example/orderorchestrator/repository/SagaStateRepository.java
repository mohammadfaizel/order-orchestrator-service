package com.example.orderorchestrator.repository;

import com.example.orderorchestrator.model.SagaState;
import org.springframework.data.mongodb.repository.MongoRepository;

import java.util.Optional;

public interface SagaStateRepository extends MongoRepository<SagaState, String> {
    Optional<SagaState> findByOrderId(Long orderId);
}
