# Transaction System - Kafka Event-Driven Microservices

A complete transaction system built with Spring Boot microservices using Kafka event-driven architecture and SAGA pattern for distributed transactions.

## 🏗️ System Architecture
Client → API Gateway → Order Service (SAGA Orchestrator)
↓
Kafka Events → [Stock Service, Payment Service]


**Event Flow:**
ORDER_CREATED → STOCK_RESERVED → PAYMENT_PROCESSED → ORDER_COMPLETED
↓ ↓ ↓
Compensation ← STOCK_RELEASE ← PAYMENT_FAILED

## 📋 Services Overview

| Service | Port | Database | Description |
|---------|------|----------|-------------|
| API Gateway | 8080 | - | Single entry point with routing, auth, and filters |
| Order Service | 8081 | H2 (`~/orderdb-kafka`) | SAGA orchestrator, order management |
| Stock Service | 8082 | H2 (`~/stockdb-kafka`) | Inventory management, stock reservation |
| Payment Service | 8083 | H2 (`~/paymentdb-kafka`) | Payment processing |

## 🚀 Quick Start

### Prerequisites

- Java 17 or higher
- Maven 3.6+
- Apache Kafka (running on localhost:9092)
- (Optional) Redis for rate limiting

### 1. Clone and Build

```bash
# Clone the project
git clone <repository-url>
cd transaction-system-kafka

# Build all services (build common-events first)
mvn clean install -pl common-events
mvn clean package
```
SAGA Pattern Flow
Successful Transaction Flow
Client creates order → ORDER_CREATED event

Stock Service reserves stock → STOCK_RESERVED event

Payment Service processes payment → PAYMENT_PROCESSED event

Order Service completes order → ORDER_COMPLETED status

Stock Service finalizes reservation

Compensation Flow (Payment Failure)
Payment fails → PAYMENT_FAILED event

Order Service cancels order → ORDER_CANCELLED status

Stock Service releases reserved stock (compensation)

### 1. Add Product to Stock

   POST /api/stocks

   Headers:
   ```bash
Content-Type: application/json
X-API-Key: test-api-key-2024
```
Body:
  ```bash
{
    "barcode": "123456",
    "productName": "Gaming Laptop",
    "price": 999.99,
    "quantity": 10
}
```
### 2. Check Stock
   GET /api/stocks/123456

 Headers:
```bash
X-API-Key: test-api-key-2024

```
### 3. Create Order (Triggers SAGA)
   POST /api/orders

Headers:
  ```bash
Content-Type: application/json
X-API-Key: test-api-key-2024
```
Body:
  ```bash
{
  "barcode": "123456",
  "price": 999.99,
  "quantity": 2
}
```
### 4. Get Order Status
   GET /api/orders/1

  Headers:
```bash
X-API-Key: test-api-key-2024
```
### 5. Get Payment by ID
   GET /api/payments/{id}

Headers:
```bash
X-API-Key: test-api-key-2024
```

Expected Response (Success):
```bash
{
    "paymentId": "a1b2c3d4-e5f6-7890-abcd-ef1234567890",
    "orderId": 1,
    "amount": 1999.98,
    "paymentDate": "2024-01-15T10:30:05",
    "status": "SUCCESS",
    "transactionId": "TXN1705314605000"
}
```
Expected Response (Failed):
```bash
{
  "paymentId": "a1b2c3d4-e5f6-7890-abcd-ef1234567890",
    "orderId": 1,
    "amount": 1999.98,
    "paymentDate": "2024-01-15T10:30:05",
    "status": "FAILED",
    "transactionId": null
}
```
### 6. Get Payment by Order ID
   GET /api/payments/orders/1

 Headers:
```bash
X-API-Key: test-api-key-2024
```
## Health Checks
### 7. Service Health Check
   GET /api/payments/health

Headers:
```bash
X-API-Key: test-api-key-2024
```
Expected Response:
```bash
"Payment Service is running"
```
## Use Case 1: Successful Order (Complete SAGA Flow)
### Step 1: Initialize Stock

Request: POST /api/stock

Body:
```bash
{
    "barcode": "123456",
    "productName": "Gaming Laptop",
    "price": 999.99,
    "quantity": 10
}
```
### Step 2: Create Order (Triggers SAGA)

Request: POST /api/orders

Body:
```bash
{
  "barcode": "123456",
  "price": 999.99,
  "quantity": 2
}
```
Initial Response: Order status will be PENDING

### Step 3: Monitor Order Status

Request: GET /api/orders/1

Poll this endpoint every 2-3 seconds

Final Status: Should become COMPLETED

### Step 4: Check Payment

Request: GET /api/payments/orders/1

Expected: Payment status SUCCESS

### Step 5: Verify Stock Updated

Request: GET /api/stocks/123456

Expected: Quantity reduced from 10 to 8

## Use Case 2: Payment Failure (Compensation Flow)
## Step 1: Create Order (20% chance of payment failure)

Request: POST /api/orders

Body:
```bash
{
  "barcode": "123456",
  "price": 999.99,
  "quantity": 1
}
```
### Step 2: Monitor Order Status

Request: GET /api/orders/2

Possible Outcomes:

Success: Status becomes COMPLETED

Failure: Status becomes CANCELLED

### Step 3: Check Compensation (if failed)

Request: GET /api/stocks/123456

Expected: Stock quantity remains unchanged (compensation released reserved stock)

## Use Case 3: Insufficient Stock
### Step 1: Try to Order More Than Available

Request: POST /api/orders

Body:
```bash
{
  "barcode": "123456",
  "price": 999.99,
  "quantity": 100
}
```
Expected Response:
```bash
{
  "timestamp": "2024-01-15T10:35:00",
  "status": 400,
  "error": "Bad Request",
  "message": "Insufficient stock",
  "path": "/api/orders"
}
```
## Use Case 4: Multiple Products Workflow
### Step 1: Add Multiple Products

Request: POST /api/stock

Body:
```bash
{
  "barcode": "789012",
  "productName": "Wireless Mouse",
  "price": 29.99,
  "quantity": 50
}
```
### Step 2: Create Orders for Different Products

Request: POST /api/orders

Body:
```bash
{
  "barcode": "789012",
  "price": 29.99,
  "quantity": 5
}
```

