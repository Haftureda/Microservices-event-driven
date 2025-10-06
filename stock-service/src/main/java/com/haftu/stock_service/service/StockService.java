package com.haftu.stock_service.service;

import com.haftu.commonevents.events.EventTypes;
import com.haftu.commonevents.events.OrderEvent;
import com.haftu.commonevents.events.TopicNames;
import com.haftu.stock_service.model.Stock;
import com.haftu.stock_service.repository.StockRepository;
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
public class StockService {

    private static final Logger logger = LoggerFactory.getLogger(StockService.class);

    @Autowired
    private StockRepository stockRepository;

    @Autowired
    private KafkaTemplate<String, Object> kafkaTemplate;

    @KafkaListener(topics = TopicNames.ORDER_EVENTS, groupId = "stock-service-group")
    public void handleOrderEvents(OrderEvent event) {
        logger.info("Received event: {} for order: {}", event.getEventType(), event.getOrderId());

        if (EventTypes.ORDER_CREATED.equals(event.getEventType())) {
            processStockReservation(event);
        }
    }

    @KafkaListener(topics = TopicNames.STOCK_EVENTS, groupId = "stock-service-group")
    public void handleStockEvents(OrderEvent event) {
        logger.info("Received stock event: {} for order: {}", event.getEventType(), event.getOrderId());

        if (EventTypes.STOCK_UPDATED.equals(event.getEventType())) {
            finalizeStockUpdate(event);
        } else if (EventTypes.COMPENSATE_STOCK.equals(event.getEventType())) {
            compensateStock(event);
        }
    }

    private void processStockReservation(OrderEvent event) {
        try {
            Optional<Stock> stockOpt = stockRepository.findByBarcode(event.getBarcode());

            if (stockOpt.isEmpty()) {
                throw new RuntimeException("Product not found: " + event.getBarcode());
            }

            Stock stock = stockOpt.get();

            if (stock.getQuantity() >= event.getQuantity()) {
                // Reserve stock
                stock.setQuantity(stock.getQuantity() - event.getQuantity());
                stock.setLastUpdated(LocalDateTime.now());
                stockRepository.save(stock);

                logger.info("Stock reserved for order: {}, product: {}", event.getOrderId(), event.getBarcode());

                // Publish STOCK_RESERVED event
                OrderEvent stockReservedEvent = new OrderEvent(
                        EventTypes.STOCK_RESERVED,
                        event.getOrderId(),
                        event.getBarcode(),
                        event.getPrice(),
                        event.getQuantity(),
                        event.getTotalAmount(),
                        "STOCK_RESERVED"
                );
                kafkaTemplate.send(TopicNames.SAGA_ORCHESTRATOR, stockReservedEvent);

            } else {
                logger.warn("Insufficient stock for order: {}, product: {}", event.getOrderId(), event.getBarcode());

                // Publish STOCK_RESERVATION_FAILED event
                OrderEvent stockFailedEvent = new OrderEvent(
                        EventTypes.STOCK_RESERVATION_FAILED,
                        event.getOrderId(),
                        event.getBarcode(),
                        event.getPrice(),
                        event.getQuantity(),
                        event.getTotalAmount(),
                        "STOCK_RESERVATION_FAILED"
                );
                kafkaTemplate.send(TopicNames.SAGA_ORCHESTRATOR, stockFailedEvent);
            }

        } catch (Exception e) {
            logger.error("Error processing stock reservation for order: {}", event.getOrderId(), e);

            OrderEvent stockFailedEvent = new OrderEvent(
                    EventTypes.STOCK_RESERVATION_FAILED,
                    event.getOrderId(),
                    event.getBarcode(),
                    event.getPrice(),
                    event.getQuantity(),
                    event.getTotalAmount(),
                    "STOCK_RESERVATION_FAILED"
            );
            kafkaTemplate.send(TopicNames.SAGA_ORCHESTRATOR, stockFailedEvent);
        }
    }

    private void finalizeStockUpdate(OrderEvent event) {
        logger.info("Stock finalized for order: {}", event.getOrderId());
        // In production, you might move from reserved to sold status
    }

    private void compensateStock(OrderEvent event) {
        // Compensation: Restore stock
        Optional<Stock> stockOpt = stockRepository.findByBarcode(event.getBarcode());
        if (stockOpt.isPresent()) {
            Stock stock = stockOpt.get();
            stock.setQuantity(stock.getQuantity() + event.getQuantity());
            stock.setLastUpdated(LocalDateTime.now());
            stockRepository.save(stock);
            logger.info("Stock compensation completed for order: {}", event.getOrderId());
        }
    }

    // REST endpoints
    public Stock addStock(Stock stock) {
        stock.setLastUpdated(LocalDateTime.now());
        return stockRepository.save(stock);
    }

    public Stock getStock(String barcode) {
        return stockRepository.findByBarcode(barcode)
                .orElseThrow(() -> new RuntimeException("Product not found"));
    }
}