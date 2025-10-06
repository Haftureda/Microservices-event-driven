package com.haftu.orderservice.service;

import com.haftu.commonevents.events.EventTypes;
import com.haftu.commonevents.events.OrderEvent;
import com.haftu.commonevents.events.TopicNames;
import com.haftu.orderservice.model.Order;
import com.haftu.orderservice.repository.OrderRepository;
import jakarta.transaction.Transactional;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import java.time.LocalDateTime;
import java.util.Optional;

@Service
@Transactional
public class OrderService {

    private static final Logger logger = LoggerFactory.getLogger(OrderService.class);

    @Autowired
    private OrderRepository orderRepository;

    @Autowired
    private KafkaTemplate<String, Object> kafkaTemplate;

    public Order createOrder(Order order) {
        order.setTransactionDate(LocalDateTime.now());
        order.setStatus("PENDING");

        Order savedOrder = orderRepository.save(order);
        logger.info("Order created with ID: {}", savedOrder.getId());

        Double totalAmount = savedOrder.getPrice() * savedOrder.getQuantity();

        // Publish ORDER_CREATED event to start SAGA
        OrderEvent orderEvent = new OrderEvent(
                EventTypes.ORDER_CREATED,
                savedOrder.getId(),
                savedOrder.getBarcode(),
                savedOrder.getPrice(),
                savedOrder.getQuantity(),
                totalAmount,
                "PENDING"
        );

        kafkaTemplate.send(TopicNames.ORDER_EVENTS, orderEvent);
        logger.info("Published ORDER_CREATED event: {}", orderEvent);

        return savedOrder;
    }

    @KafkaListener(topics = TopicNames.SAGA_ORCHESTRATOR, groupId = "order-service-group")
    public void handleSagaEvents(OrderEvent event) {
        logger.info("Received saga event: {} for order: {}", event.getEventType(), event.getOrderId());

        Optional<Order> orderOpt = orderRepository.findById(event.getOrderId());
        if (!orderOpt.isPresent()) {
            logger.error("Order not found: {}", event.getOrderId());
            return;
        }

        Order order = orderOpt.get();

        switch (event.getEventType()) {
            case EventTypes.STOCK_RESERVED:
                logger.info("Stock reserved for order: {}, initiating payment", event.getOrderId());
                order.setStatus("PAYMENT_PENDING");
                orderRepository.save(order);

                // Trigger payment process
                OrderEvent paymentEvent = new OrderEvent(
                        EventTypes.ORDER_PENDING,
                        order.getId(),
                        order.getBarcode(),
                        order.getPrice(),
                        order.getQuantity(),
                        event.getTotalAmount(),
                        "PAYMENT_PENDING"
                );
                kafkaTemplate.send(TopicNames.PAYMENT_EVENTS, paymentEvent);
                break;

            case EventTypes.PAYMENT_PROCESSED:
                logger.info("Payment processed for order: {}, completing order", event.getOrderId());
                order.setStatus("COMPLETED");
                order.setPaymentId(event.getEventId());
                orderRepository.save(order);

                // Notify stock service to finalize
                OrderEvent stockUpdateEvent = new OrderEvent(
                        EventTypes.STOCK_UPDATED,
                        order.getId(),
                        order.getBarcode(),
                        order.getPrice(),
                        order.getQuantity(),
                        event.getTotalAmount(),
                        "COMPLETED"
                );
                kafkaTemplate.send(TopicNames.STOCK_EVENTS, stockUpdateEvent);
                break;

            case EventTypes.STOCK_RESERVATION_FAILED:
            case EventTypes.PAYMENT_FAILED:
                logger.warn("{} for order: {}, cancelling order", event.getEventType(), event.getOrderId());
                order.setStatus("CANCELLED");
                orderRepository.save(order);

                // Trigger compensation for payment failure
                if (EventTypes.PAYMENT_FAILED.equals(event.getEventType())) {
                    OrderEvent compensateStockEvent = new OrderEvent(
                            EventTypes.COMPENSATE_STOCK,
                            order.getId(),
                            order.getBarcode(),
                            order.getPrice(),
                            order.getQuantity(),
                            event.getTotalAmount(),
                            "CANCELLED"
                    );
                    kafkaTemplate.send(TopicNames.STOCK_EVENTS, compensateStockEvent);
                }
                break;
        }
    }

    public Order getOrder(Long id) {
        return orderRepository.findById(id)
                .orElseThrow(() -> new RuntimeException("Order not found"));
    }
}