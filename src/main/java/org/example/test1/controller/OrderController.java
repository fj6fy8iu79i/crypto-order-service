package org.example.test1.controller;

import java.util.List;
import java.util.UUID;
import lombok.RequiredArgsConstructor;
import org.example.test1.domain.Order;
import org.example.test1.dto.OrderDto;
import org.example.test1.repository.OrderRepository;
import org.springframework.http.ResponseEntity;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/orders")
@RequiredArgsConstructor
public class OrderController {

    private final KafkaTemplate<String, Object> kafkaTemplate;
    private final OrderRepository orderRepository;

    @PostMapping
    public ResponseEntity<String> createOrder(@RequestBody OrderDto orderDto) {
        kafkaTemplate.send("crypto-orders", orderDto.getUsername(), orderDto);

        return ResponseEntity.accepted().body("Order enqueued");
    }

    @PostMapping("/bulk")
    public ResponseEntity<String> createMultipleOrders(@RequestBody List<OrderDto> orders) {
        for (OrderDto order : orders) {
            kafkaTemplate.send("crypto-orders", order);
        }
        return ResponseEntity.ok("Все ордеры (" + orders.size() + " шт.) успешно отправлены в Kafka!");
    }

    @GetMapping("/{id}")
    public ResponseEntity<Order> getOrderById(@PathVariable UUID id) {
        return orderRepository.findById(id)
            .map(ResponseEntity::ok)
            .orElse(ResponseEntity.notFound().build());
    }
}