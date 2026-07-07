package org.example.test1.service;

import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Counter;
import java.util.UUID;
import lombok.extern.slf4j.Slf4j;
import org.example.test1.domain.Order;
import org.example.test1.domain.OrderStatus;
import org.example.test1.dto.OrderResultDto;
import org.example.test1.repository.OrderRepository;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Async;
import org.springframework.stereotype.Service;

@Slf4j
@Service
public class OrderProcessingService {

    private final OrderRepository orderRepository;
    private final KafkaTemplate<String, Object> kafkaTemplate;
    private final MeterRegistry meterRegistry;

    public OrderProcessingService(OrderRepository orderRepository, KafkaTemplate<String, Object> kafkaTemplate, MeterRegistry meterRegistry) {
        this.orderRepository = orderRepository;
        this.kafkaTemplate = kafkaTemplate;
        this.meterRegistry = meterRegistry;
    }

    @Async
    public void processOrder(UUID orderId) {
        log.info("Началась асинхронная обработка ордера в потоке: {}", Thread.currentThread().getName());

        Order order = orderRepository.findById(orderId).orElse(null);
        if (order == null) {
            log.error("Ордер с ID {} не найден для обработки", orderId);
            return;
        }

        String message = "Ордер успешно обработан";
        try {
            Thread.sleep(2000);

            if (order.getAmount() <= 0 || order.getPrice() <= 0 || order.getAmount() > 100) {
                order.setStatus(OrderStatus.FAILED);
                log.warn("Ордер {} отклонен", order.getId());
            } else {
                order.setStatus(OrderStatus.COMPLETED);
                log.info("Ордер {} успешно выполнен!", order.getId());
            }

        } catch (InterruptedException e) {
            order.setStatus(OrderStatus.FAILED);
            message = "Ошибка при обработке ордера";
            Thread.currentThread().interrupt();
        }

        orderRepository.save(order);

        Counter.builder("crypto_orders_processed_total")
            .description("Общее количество обработанных ордеров")
            .tag("crypto", order.getCryptoCurrency())
            .tag("status", order.getStatus().name())
            .register(meterRegistry)
            .increment();

        OrderResultDto resultDto = new OrderResultDto(
            order.getId(),
            order.getUsername(),
            order.getStatus().name(),
            message
        );

        kafkaTemplate.send("order-results", resultDto.getUsername(), resultDto);
        log.info("Результат обработки ордера {} отправлен в Kafka топик order-results", order.getId());
    }
}