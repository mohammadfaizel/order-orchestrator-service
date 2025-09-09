package com.example.orderorchestrator.model;

import lombok.*;
import org.springframework.data.annotation.Id;
import org.springframework.data.mongodb.core.mapping.Document;

import java.util.List;

@Data
@AllArgsConstructor
@NoArgsConstructor
@Builder
@Document(collection = "sagas")
public class SagaState {

    @Id
    private String id;

    private Long orderId;
    private String status;
    private Double amount;
    private List<OrderItem> items;

    @Data
    @AllArgsConstructor
    @NoArgsConstructor
    @Builder
    public static class OrderItem {
        private String sku;
        private int qty;
    }
}
