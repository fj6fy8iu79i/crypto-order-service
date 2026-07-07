package org.example.test1.dto;

import lombok.Data;

@Data
public class OrderDto {
    private String username;
    private String cryptoCurrency;
    private double amount;
    private double price;
}
