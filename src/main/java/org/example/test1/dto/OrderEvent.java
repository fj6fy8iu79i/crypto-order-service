package org.example.test1.dto;

import lombok.Data;

@Data
public class OrderEvent {
    private String orderId;
    private String pair;
    private Double amount;
    private String type;
}