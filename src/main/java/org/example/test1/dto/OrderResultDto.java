package org.example.test1.dto;

import java.util.UUID;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@NoArgsConstructor
@AllArgsConstructor
public class OrderResultDto {
    private UUID orderId;
    private String username;
    private String status;
    private String message;
}
