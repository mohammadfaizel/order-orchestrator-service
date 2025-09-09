package com.example.orderorchestrator.model;

import lombok.*;

@Data
@AllArgsConstructor
@NoArgsConstructor
@Builder
public class PaymentProcessedEvent {
    private Long orderId;
    private boolean success; // true = payment succeeded, false = failed
}
