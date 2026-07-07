package org.example.test1.consumer;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.example.test1.domain.Order;
import org.example.test1.domain.OrderStatus;
import org.example.test1.dto.OrderDto;
import org.example.test1.repository.OrderRepository;
import org.example.test1.service.OrderProcessingService;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Slf4j
@Component
@RequiredArgsConstructor
public class OrderConsumer {

    private final OrderRepository orderRepository;
    private final OrderProcessingService orderProcessingService;

    @KafkaListener(topics = "crypto-orders", groupId = "crypto-processing-group")
    public void consume(OrderDto orderDto) {
        log.info("Получено новое сообщение из Kafka для пользователя: {}", orderDto.getUsername());

            Order order = Order.builder()
                .username(orderDto.getUsername())
                .cryptoCurrency(orderDto.getCryptoCurrency())
                .amount(orderDto.getAmount())
                .price(orderDto.getPrice())
                .status(OrderStatus.PENDING)
                .build();

            Order savedOrder = orderRepository.save(order);
            log.info("Ордер успешно сохранен в БД со статусом PENDING. ID: {}", savedOrder.getId());

            orderProcessingService.processOrder(savedOrder.getId());
    }
}