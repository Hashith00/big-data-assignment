# Order Processing System – Kafka + Spring Boot + Avro

This project demonstrates a **simple event-driven order pipeline** using:

- Spring Boot
- Kafka
- Avro Serialization (with Schema Registry)
- Retry logic (3 attempts)
- Dead Letter Queue (DLQ)
- Real-time price aggregation

---

## System Overview

When a user sends a POST request:

1. The API calls the **Kafka Producer**
2. The order is published to the topic:

```
order.requested
```

3. A Kafka Consumer reads the message
4. Saves the order to the **database**
5. Updates the **running average price**
6. Publishes the stats to:

```
product-stats
```

If consumer fails → retry 3 times → still fails → message goes to:

```
order.requested.dlq
```

---

## Architecture Diagram

![Data Flow Diagram](images/Data_Flow.png)

---

## Sequence Diagram

![Sequence Diagram](images/Sequence_diagram.png)

---

## Kafka Topics Used

| Purpose           | Topic                 |
| ----------------- | --------------------- |
| Main order events | `order.requested`     |
| Dead letter queue | `order.requested.dlq` |
| Stats output      | `product-stats`       |

---

## Avro + Schema Registry

Orders are serialized using Avro and registered in the **Schema Registry**.  
Consumers use `KafkaAvroDeserializer` to read messages safely.

---

## Retry & DLQ

The consumer retries **3 times**.  
If all attempts fail → message is moved to:

```
order.requested.dlq
```
