package com.haftu.commonevents.events;

public class EventTypes {
    // Order Service Events
    public static final String ORDER_CREATED = "ORDER_CREATED";
    public static final String ORDER_PENDING = "ORDER_PENDING";
    public static final String ORDER_COMPLETED = "ORDER_COMPLETED";
    public static final String ORDER_CANCELLED = "ORDER_CANCELLED";
    public static final String ORDER_FAILED = "ORDER_FAILED";

    // Stock Service Events
    public static final String STOCK_RESERVED = "STOCK_RESERVED";
    public static final String STOCK_RESERVATION_FAILED = "STOCK_RESERVATION_FAILED";
    public static final String STOCK_UPDATED = "STOCK_UPDATED";

    // Payment Service Events
    public static final String PAYMENT_PROCESSED = "PAYMENT_PROCESSED";
    public static final String PAYMENT_FAILED = "PAYMENT_FAILED";

    // Compensation Events
    public static final String COMPENSATE_STOCK = "COMPENSATE_STOCK";
    public static final String COMPENSATE_PAYMENT = "COMPENSATE_PAYMENT";
}