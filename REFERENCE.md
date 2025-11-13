# JP Morgan Midas Project - Complete Reference Guide

## Table of Contents
1. [Project Overview](#project-overview)
2. [Key Concepts & Definitions](#key-concepts--definitions)
3. [Technologies Deep Dive](#technologies-deep-dive)
4. [Architecture Patterns](#architecture-patterns)
5. [Interview Preparation](#interview-preparation)
6. [Scenario-Based Questions](#scenario-based-questions)
7. [Code Snippets Reference](#code-snippets-reference)

---

## Project Overview

**Midas Core**: A financial transaction processing system that receives, validates, records transactions, and provides balance inquiry functionality.

**Tech Stack**: Spring Boot, Kafka, JPA/Hibernate, H2 Database, REST APIs

**Key Features**:
- Asynchronous transaction processing via Kafka
- Transaction validation (user existence, sufficient balance)
- Incentive calculation via external REST API
- Persistent storage with relational database
- Balance query REST API

---

## Key Concepts & Definitions

### Spring Boot
**Definition**: An opinionated framework built on top of Spring that simplifies application setup and configuration through auto-configuration and convention over configuration.

**Key Features**:
- Embedded servers (Tomcat, Jetty)
- Starter dependencies for quick setup
- Auto-configuration based on classpath
- Production-ready features (health checks, metrics)

**When to Use**: Building microservices, REST APIs, or any Java application where you want rapid development with minimal configuration.

---

### Dependency Injection (DI)
**Definition**: A design pattern where objects receive their dependencies from external sources rather than creating them internally.

**Spring Implementation**:
- `@Autowired` - Automatic injection
- Constructor injection (recommended)
- Field injection
- Setter injection

**Benefits**:
- Loose coupling
- Easier testing (mock dependencies)
- Better code organization

**Example**:
```java
@Service
public class TransactionService {
    private final UserRepository userRepository;
    
    // Constructor injection
    public TransactionService(UserRepository userRepository) {
        this.userRepository = userRepository;
    }
}
```

---

### Apache Kafka
**Definition**: A distributed event streaming platform for high-throughput, fault-tolerant message queuing.

**Core Concepts**:
- **Topic**: Named channel/category for messages
- **Producer**: Publishes messages to topics
- **Consumer**: Reads messages from topics
- **Consumer Group**: Set of consumers sharing workload
- **Partition**: Topic subdivision for parallelism
- **Offset**: Unique ID for each message in partition

**Benefits**:
- **Decoupling**: Producers and consumers independent
- **Asynchronous**: Non-blocking communication
- **Scalability**: Multiple producers/consumers
- **Durability**: Messages persisted to disk
- **Fault Tolerance**: Replication across brokers

**When to Use**:
- High-volume message processing
- Event-driven architectures
- Real-time data pipelines
- Microservices communication

---

### JPA (Java Persistence API)
**Definition**: A specification for object-relational mapping (ORM) in Java, providing a standard way to map Java objects to database tables.

**Hibernate**: Most popular JPA implementation

**Key Annotations**:
- `@Entity` - Marks class as database table
- `@Id` - Primary key
- `@GeneratedValue` - Auto-increment strategy
- `@Column` - Column customization
- `@ManyToOne` - Many records reference one
- `@OneToMany` - One record has many
- `@JoinColumn` - Foreign key specification
- `@Transactional` - Transaction boundary

**Benefits**:
- Database abstraction
- Automatic SQL generation
- Object-oriented database operations
- Lazy/eager loading strategies

---

### REST API
**Definition**: Representational State Transfer - architectural style for distributed systems using HTTP methods.

**HTTP Methods**:
- **GET** - Retrieve resource
- **POST** - Create resource
- **PUT** - Update entire resource
- **PATCH** - Partial update
- **DELETE** - Remove resource

**REST Principles**:
- Stateless (no session on server)
- Resource-based URLs
- Standard HTTP methods
- JSON/XML representation
- HATEOAS (optional)

**Spring Annotations**:
- `@RestController` - REST endpoint class
- `@GetMapping`, `@PostMapping` - Method mappings
- `@RequestParam` - Query parameters
- `@PathVariable` - URL path variables
- `@RequestBody` - Request payload

---

### H2 Database
**Definition**: Lightweight, in-memory Java SQL database ideal for development and testing.

**Characteristics**:
- In-memory mode (data lost on restart)
- File-based mode (persistent)
- JDBC compatible
- Web console for debugging
- Fast for unit tests

**Production Alternative**: PostgreSQL, MySQL, Oracle

---

### Transaction Management
**Definition**: Ensuring database operations are atomic (all-or-nothing), consistent, isolated, and durable (ACID properties).

**Spring `@Transactional`**:
- Wraps method in database transaction
- Auto-commit on success
- Auto-rollback on exception
- Critical for financial operations

**Example**:
```java
@Transactional
public void processTransaction(Transaction transaction) {
    // Multiple DB operations
    // All succeed or all rollback
}
```

---

## Technologies Deep Dive

### Spring Boot Configuration

**application.yml Structure**:
```yaml
# Server Configuration
server:
  port: 8080

# Database
spring:
  datasource:
    url: jdbc:h2:mem:testdb
    username: sa
    password: 
  
  # JPA/Hibernate
  jpa:
    hibernate:
      ddl-auto: update  # create, update, validate, none
    show-sql: true
  
  # Kafka
  kafka:
    bootstrap-servers: localhost:9092
    consumer:
      group-id: my-group
      auto-offset-reset: earliest
    producer:
      key-serializer: StringSerializer
      value-serializer: JsonSerializer
```

---

### Kafka Integration Pattern

**Producer Configuration**:
```java
@Configuration
public class KafkaProducerConfig {
    @Bean
    public ProducerFactory<String, Object> producerFactory() {
        Map<String, Object> config = new HashMap<>();
        config.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        config.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        config.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, JsonSerializer.class);
        return new DefaultKafkaProducerFactory<>(config);
    }
}
```

**Consumer (Listener)**:
```java
@Component
public class TransactionListener {
    @KafkaListener(topics = "transactions", groupId = "my-group")
    public void listen(Transaction transaction) {
        // Process message
    }
}
```

**Key Points**:
- Use JSON serialization for complex objects
- Configure trusted packages for security
- Handle deserialization errors gracefully
- Use consumer groups for load balancing

---

### JPA Entity Relationships

**One-to-Many / Many-to-One**:
```java
@Entity
public class TransactionRecord {
    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;
    
    @ManyToOne  // Many transactions -> One user
    @JoinColumn(name = "sender_id")
    private UserRecord sender;
    
    @ManyToOne
    @JoinColumn(name = "recipient_id")
    private UserRecord recipient;
    
    private float amount;
}
```

**Repository Pattern**:
```java
public interface UserRepository extends CrudRepository<UserRecord, Long> {
    UserRecord findById(long id);
    List<UserRecord> findByName(String name);
    // Spring generates implementation automatically
}
```

---

### REST Client with RestTemplate

```java
@Service
public class IncentiveService {
    private final RestTemplate restTemplate;
    
    public float getIncentive(Transaction transaction) {
        Incentive response = restTemplate.postForObject(
            "http://localhost:8080/incentive",
            transaction,
            Incentive.class
        );
        return response != null ? response.getAmount() : 0.0f;
    }
}
```

**Alternative**: WebClient (reactive, non-blocking)

---

## Architecture Patterns

### Layered Architecture
```
Controller Layer (REST endpoints)
       ↓
Service Layer (Business logic)
       ↓
Repository Layer (Data access)
       ↓
Database
```

**Benefits**:
- Separation of concerns
- Easy to test each layer
- Clear responsibilities
- Maintainable codebase

---

### Event-Driven Architecture
```
Producer → Kafka Topic → Consumer
```

**Characteristics**:
- Asynchronous processing
- Loose coupling
- Scalable
- Fault-tolerant

**Use Cases**:
- Order processing
- Notification systems
- Data synchronization
- Real-time analytics

---

### Microservices Architecture

**Midas Project Example**:
- **Midas Core**: Transaction processing
- **Incentive API**: Calculate rewards
- **Future**: Balance Query Service, User Service, etc.

**Communication**:
- REST APIs for synchronous requests
- Kafka for asynchronous events

**Benefits**:
- Independent deployment
- Technology diversity
- Fault isolation
- Scalability per service


**End of Reference Guide**

*Last Updated: November 2024*
*Project: JP Morgan Midas Core Simulation*