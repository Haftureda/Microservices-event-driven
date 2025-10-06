package com.haftu.payment_service.service;

import com.haftu.commonevents.events.EventTypes;
import com.haftu.commonevents.events.OrderEvent;
import com.haftu.commonevents.events.TopicNames;
import com.haftu.payment_service.model.Payment;
import com.haftu.payment_service.repository.PaymentRepository;
import jakarta.transaction.Transactional;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import java.time.LocalDateTime;
import java.util.Optional;
import java.util.UUID;

@Service
@Transactional
public class PaymentService {

    private static final Logger logger = LoggerFactory.getLogger(PaymentService.class);

    @Autowired
    private PaymentRepository paymentRepository;

    @Autowired
    private KafkaTemplate<String, Object> kafkaTemplate;

    @KafkaListener(topics = TopicNames.PAYMENT_EVENTS, groupId = "payment-service-group")
    public void handlePaymentEvents(OrderEvent event) {
        logger.info("Received payment event: {} for order: {}", event.getEventType(), event.getOrderId());

        if (EventTypes.ORDER_PENDING.equals(event.getEventType())) {
            processPayment(event);
        }
    }

    private void processPayment(OrderEvent event) {
        try {
            // Check if payment already exists
            Optional<Payment> existingPayment = paymentRepository.findByOrderId(event.getOrderId());
            if (existingPayment.isPresent()) {
                logger.info("Payment already exists for order: {}", event.getOrderId());
                return;
            }

            // Simulate payment processing (80% success rate)
            boolean success = Math.random() > 0.2;

            Payment payment = new Payment();
            payment.setPaymentId(UUID.randomUUID().toString());
            payment.setOrderId(event.getOrderId());
            payment.setAmount(event.getTotalAmount());
            payment.setPaymentDate(LocalDateTime.now());

            if (success) {
                payment.setStatus("SUCCESS");
                payment.setTransactionId("TXN" + System.currentTimeMillis());
                paymentRepository.save(payment);

                logger.info("Payment successful for order: {}", event.getOrderId());

                // Publish PAYMENT_PROCESSED event
                OrderEvent paymentProcessedEvent = new OrderEvent(
                        EventTypes.PAYMENT_PROCESSED,
                        event.getOrderId(),
                        event.getBarcode(),
                        event.getPrice(),
                        event.getQuantity(),
                        event.getTotalAmount(),
                        "PAYMENT_SUCCESS"
                );
                kafkaTemplate.send(TopicNames.SAGA_ORCHESTRATOR, paymentProcessedEvent);

            } else {
                payment.setStatus("FAILED");
                payment.setTransactionId(null);
                paymentRepository.save(payment);

                logger.warn("Payment failed for order: {}", event.getOrderId());

                // Publish PAYMENT_FAILED event
                OrderEvent paymentFailedEvent = new OrderEvent(
                        EventTypes.PAYMENT_FAILED,
                        event.getOrderId(),
                        event.getBarcode(),
                        event.getPrice(),
                        event.getQuantity(),
                        event.getTotalAmount(),
                        "PAYMENT_FAILED"
                );
                kafkaTemplate.send(TopicNames.SAGA_ORCHESTRATOR, paymentFailedEvent);
            }

        } catch (Exception e) {
            logger.error("Error processing payment for order: {}", event.getOrderId(), e);

            OrderEvent paymentFailedEvent = new OrderEvent(
                    EventTypes.PAYMENT_FAILED,
                    event.getOrderId(),
                    event.getBarcode(),
                    event.getPrice(),
                    event.getQuantity(),
                    event.getTotalAmount(),
                    "PAYMENT_FAILED"
            );
            kafkaTemplate.send(TopicNames.SAGA_ORCHESTRATOR, paymentFailedEvent);
        }
    }

    // REST endpoints
    public Payment getPayment(String paymentId) {
        return paymentRepository.findById(paymentId)
                .orElseThrow(() -> new RuntimeException("Payment not found"));
    }

    public Payment getPaymentByOrderId(Long orderId) {
        return paymentRepository.findByOrderId(orderId)
                .orElseThrow(() -> new RuntimeException("Payment not found for order"));
    }
}