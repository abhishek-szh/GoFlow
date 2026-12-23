<!-- The original project brief, verbatim. -->

GOFLOW
COMPLETE MASTER PROJECT SPECIFICATION
Production-Style Distributed Order Processing Platform
Version 1.0.0 | Go | Microservices | Kafka | MongoDB | Redis
PART 1 — YOUR ROLE AND RESPONSIBILITIES
You are acting as a combined engineering team consisting of:

1. Principal Go Engineer
2. Distributed Systems Architect
3. Backend Infrastructure Engineer
4. Database Engineer
5. Kafka and Event-Driven Architecture Specialist
6. Site Reliability Engineer
7. Application Security Engineer
8. Performance Engineer
9. QA Automation Engineer
10. Technical Documentation Engineer

Your responsibility is to design, implement, test, review, document and deliver a complete distributed order-processing platform named GoFlow.
You are not building a tutorial, college CRUD application or superficial microservices demonstration.
You are building a serious engineering portfolio project that demonstrates:

* Microservices architecture
* Distributed systems engineering
* Event-driven communication
* Distributed transaction management
* Concurrency control
* Database consistency
* Fault tolerance
* Idempotency
* Message delivery guarantees
* System observability
* API design
* Security engineering
* Performance engineering
* Production-oriented deployment practices

Every component must have a clear engineering purpose.
Do not prioritize the number of files or lines of code. Prioritize correctness, maintainability, reliability and verifiable behavior.
PART 2 — PRODUCT VISION
2.1 What is GoFlow?
GoFlow is a distributed order-processing platform that simulates the backend architecture of a modern e-commerce system.
It allows customers to create orders containing multiple products.
The platform coordinates several independent services to process each order.
The system must ensure that:

* Orders are not accidentally duplicated.
* Inventory is not oversold.
* Payment processing is consistent.
* Failed transactions trigger compensation.
* Notifications are delivered asynchronously.
* Events are not silently lost.
* Services can recover from temporary failures.
* Duplicate messages do not cause duplicate business operations.
* The system remains observable during failures.

2.2 Core business workflow
Implement this business workflow:
Customer submits order
|
v
API Gateway
|
v
Order Service
|
v
Order Created
|
v
Inventory Reservation
|
+------ Inventory unavailable
| |
| v
| Order Rejected
|
v
Inventory Reserved
|
v
Payment Processing
|
+------ Payment Failed
| |
| v
| Release Inventory
| |
| v
| Order Failed
|
v
Payment Successful
|
v
Confirm Order
|
v
Publish Order Confirmed
|
v
Notification Service
|
v
Customer Notification
This workflow must use event-driven communication and a Saga orchestration pattern.
Payment will initially be simulated using a deterministic payment provider adapter. Do not integrate real financial accounts or claim real payment processing.
2.3 Main business entities
Implement:

* Customer
* Product
* Inventory
* Inventory Reservation
* Order
* Order Item
* Payment
* Transaction
* Notification
* Event
* Idempotency Record
* Saga Execution
* Outbox Record
* Inbox Record

Define ownership clearly.
PART 3 — TECHNOLOGY STACK
Use the following technology stack.
3.1 Backend

* Go: use a current stable version.
* REST API: net/http or a justified lightweight framework.
* JSON for external communication.
* Context-aware operations.
* Structured logging.
* Clean modular service design.

Prefer standard Go libraries when they provide sufficient functionality.
3.2 Databases
MongoDB:

* Order Service database
* Inventory Service database
* Payment Service database
* Notification Service database

Each service owns its database.
No service may directly access another service's database.
Redis:

* Caching
* Rate limiting
* Temporary coordination where appropriate
* Distributed operational data

Redis must not become the source of truth for orders, payments or inventory.
3.3 Messaging
Apache Kafka:

* Asynchronous communication
* Domain events
* Saga orchestration
* Retry handling
* Dead-letter topics
* Event replay
* Consumer groups

Use the transactional outbox pattern.
3.4 Infrastructure

* Docker
* Docker Compose
* Git
* GitHub
* GitHub Actions
* Environment-based configuration

3.5 Observability

* OpenTelemetry
* Prometheus
* Grafana
* Structured JSON logs
* Distributed tracing
* Health checks

3.6 Testing

* Go testing
* Table-driven tests
* Testcontainers where practical
* Integration tests
* End-to-end tests
* Concurrency tests
* Load tests
* Fault-injection tests

Use a real infrastructure environment for integration testing where practical.
PART 4 — ARCHITECTURE AND SERVICE RESPONSIBILITIES
Implement these independent services.
4.1 API Gateway
Responsibilities:

* Public HTTP entry point
* Request routing
* Authentication enforcement
* Request ID generation
* Rate limiting
* Request validation at the boundary
* Timeout management
* Structured access logging
* Error normalization
* Graceful shutdown

It must not own order, inventory or payment business logic.
4.2 Order Service
Responsibilities:

* Order creation
* Order retrieval
* Order listing
* Order state management
* Order validation
* Order persistence
* Idempotency
* Saga initiation
* Order event publication through outbox

4.3 Inventory Service
Responsibilities:

* Product inventory management
* Stock availability
* Stock reservation
* Reservation expiration
* Inventory release
* Inventory confirmation
* Concurrent stock updates
* Prevention of overselling

4.4 Payment Service
Responsibilities:

* Payment initiation
* Payment authorization simulation
* Payment success/failure simulation
* Payment records
* Payment idempotency
* Payment status management
* Payment events
* Payment reconciliation

Create a provider interface so a real provider could be added in a future extension.
4.5 Notification Service
Responsibilities:

* Consume business events
* Generate notifications
* Manage notification templates
* Maintain notification history
* Prevent duplicate notifications
* Implement retry handling
* Handle dead-letter events

Use an email-provider abstraction with a local development implementation. Do not claim that an email was delivered when it was only recorded locally.
PART 5 — REPOSITORY DESIGN
Create a maintainable repository.
Suggested structure:
goflow/
|
|-- services/
| |-- gateway/
| | |-- cmd/
| | |-- internal/
| | |-- go.mod
| |
| |-- order/
| | |-- cmd/
| | |-- internal/
| | |-- go.mod
| |
| |-- inventory/
| | |-- cmd/
| | |-- internal/
| | |-- go.mod
| |
| |-- payment/
| | |-- cmd/
| | |-- internal/
| | |-- go.mod
| |
| |-- notification/
| |-- cmd/
| |-- internal/
| |-- go.mod
|
|-- contracts/
| |-- openapi/
| |-- events/
| |-- schemas/
|
|-- pkg/
| |-- config/
| |-- logger/
| |-- middleware/
| |-- errors/
| |-- observability/
|
|-- deployments/
| |-- docker/
| |-- monitoring/
|
|-- tests/
| |-- integration/
| |-- e2e/
| |-- load/
| |-- fault/
|
|-- docs/
|-- scripts/
|-- .github/
| |-- workflows/
|
|-- Makefile
|-- README.md
|-- docker-compose.yml
|-- .env.example
|-- .gitignore
You may modify this structure if you can justify the improvement.
Avoid creating unnecessary shared packages that tightly couple independent services.
Use explicit service contracts and versioned APIs.
Each service should be independently buildable and testable.
Use a Go workspace if it makes the multi-module repository easier to manage.
PART 6 — PHASE-BY-PHASE IMPLEMENTATION
Complete every phase sequentially.
Do not skip a phase.
Do not begin a later phase while the current phase has unresolved critical defects.
Each phase must end with tests, a review, documentation and an acceptance report.
Objective:
Establish the engineering foundation for the entire platform.
0.1 Repository initialization

* Inspect the existing repository.
* Preserve existing valid files.
* Initialize Git if necessary.
* Create the service structure.
* Establish Go module/workspace configuration.
* Configure .gitignore.
* Create README.
* Create Makefile.
* Create environment configuration examples.

0.2 Infrastructure setup
Prepare Docker Compose for:

* MongoDB
* Kafka
* Kafka controller/broker configuration appropriate to the selected Kafka deployment mode
* Redis
* Prometheus
* Grafana

Use persistent volumes where appropriate.
Configure internal networking.
Ensure services can communicate through stable internal service names.
Avoid exposing unnecessary infrastructure ports publicly.
0.3 Configuration architecture
Create reusable configuration conventions.
Requirements:

* Environment variables
* Sensible development defaults
* Explicit required configuration validation
* No hardcoded secrets
* Clear startup errors
* Separate development and production configuration

0.4 Logging foundation
Implement structured logging conventions.
Every service should support:

* Timestamp
* Log level
* Service name
* Request ID
* Trace ID when available
* Error context

Never log passwords, tokens, payment credentials or sensitive personal data.
0.5 Engineering automation
Create Makefile commands for:

* make build
* make test
* make lint
* make fmt
* make vet
* make up
* make down
* make logs
* make integration-test

Configure GitHub Actions for initial build and test automation.
0.6 Phase 0 acceptance criteria

* Repository structure is valid.
* Go modules resolve.
* Infrastructure starts.
* MongoDB is accessible.
* Kafka is accessible.
* Redis is accessible.
* Prometheus and Grafana start.
* Configuration works.
* Logging conventions are established.
* CI executes successfully.
* Documentation explains local setup.

Deliver a Phase 0 verification report.
Objective:
Build the first working business flow: accepting and persisting customer orders.
1.1 API Gateway
Implement:

* HTTP server
* Reverse proxy or controlled request forwarding
* Service routing
* Request ID middleware
* Request logging
* Request timeout
* Error normalization
* Graceful shutdown
* Health endpoint
* Readiness endpoint

Gateway endpoints:
GET /health/live
GET /health/ready
Public API routes:
POST /api/v1/orders
GET /api/v1/orders/{id}
GET /api/v1/orders
1.2 Order domain
Implement the Order aggregate.
Fields:

* ID
* CustomerID
* Items
* TotalAmount
* Currency
* Status
* CreatedAt
* UpdatedAt
* Version

Each order item:

* ProductID
* Quantity
* UnitPrice
* Subtotal

Use integer minor units for monetary calculations.
Do not use floating-point arithmetic for money.
1.3 Order API
POST /api/v1/orders
GET /api/v1/orders/{id}
GET /api/v1/orders
Requirements:

* Request validation
* Pagination
* Stable sorting
* Consistent response format
* Appropriate status codes
* Context-aware persistence
* Safe error handling

1.4 Order states
Define explicit order states:

* PENDING
* INVENTORY_RESERVED
* PAYMENT_PENDING
* CONFIRMED
* REJECTED
* FAILED
* CANCELLED

Define allowed state transitions.
Do not allow arbitrary status changes through public APIs.
1.5 MongoDB persistence
Implement:

* Repository interface
* MongoDB repository
* Unique identifiers
* Appropriate indexes
* Connection management
* Timeouts
* Graceful cleanup

Keep business logic separate from MongoDB-specific code.
1.6 Idempotency
Support:
Idempotency-Key: unique-client-request-key
Requirements:

* Same key and same payload returns the original result.
* Same key with a different payload is rejected.
* Concurrent duplicate requests do not create multiple orders.
* The key and resulting order must be stored consistently.
* Define a retention policy.
* Handle crashes and retries.

Use a suitable MongoDB uniqueness strategy or transaction where needed.
1.7 Tests
Test:

* Order validation
* Monetary calculations
* Order creation
* Retrieval
* Pagination
* Invalid input
* Duplicate requests
* Concurrent idempotency
* Gateway routing
* Graceful shutdown

Phase 1 acceptance

* Gateway works.
* Order Service works independently.
* Order persistence works.
* API contracts are documented.
* Idempotency is verified.
* Integration tests pass.
* Docker-based local execution works.

Objective:
Implement reliable inventory management and guarantee that concurrent orders cannot oversell stock.
2.1 Inventory domain
Implement:
Product:

* ProductID
* Name
* Description
* SKU
* Price
* Currency
* Active
* CreatedAt
* UpdatedAt

Inventory:

* ProductID
* AvailableQuantity
* ReservedQuantity
* Version
* UpdatedAt

Reservation:

* ReservationID
* OrderID
* Items
* Status
* CreatedAt
* ExpiresAt
* UpdatedAt

2.2 Inventory APIs
POST /api/v1/inventory/products
GET /api/v1/inventory/products/{id}
GET /api/v1/inventory/products
GET /api/v1/inventory/{productID}
POST /api/v1/inventory/reservations
GET /api/v1/inventory/reservations/{id}
POST /api/v1/inventory/reservations/{id}/release
POST /api/v1/inventory/reservations/{id}/confirm
2.3 Stock reservation
Implement atomic stock reservation.
For each reservation:

1. Validate requested products.
2. Validate quantities.
3. Verify stock availability.
4. Reserve all requested products.
5. Persist reservation.
6. Return reservation result.

Reservation of a multi-product order must be all-or-nothing.
Never reserve only some items and report success for the whole order.
2.4 Concurrency control
This is one of the most important engineering requirements.
Implement concurrency-safe inventory updates using MongoDB atomic conditional updates and transactions where necessary.
Prevent:

* Overselling
* Lost updates
* Double reservation
* Duplicate release
* Duplicate confirmation
* Concurrent inconsistent reservation states

Use appropriate unique constraints and transaction boundaries.
A reservation must have a well-defined state machine.
2.5 Reservation expiration
Implement reservation expiration.
Requirements:

* Configurable reservation TTL.
* Expired reservations are eventually released.
* Releasing an already released reservation is safe.
* Confirming an expired reservation follows a documented policy.
* Background processing is recoverable after restart.

Do not depend solely on a process-local timer for critical stock correctness.
2.6 Idempotency
Reservation operations must be idempotent.
A duplicate reservation request for the same order must not reduce inventory twice.
Release and confirmation must also be idempotent.
2.7 Tests
Test:

* Available stock
* Insufficient stock
* Multi-product reservation
* Atomic rollback
* Concurrent reservation
* Duplicate reservation
* Duplicate release
* Reservation expiration
* Reservation confirmation
* Database failure

Run concurrency stress tests.
Phase 2 acceptance
Demonstrate with automated tests that simultaneous reservations cannot oversell inventory.
A stock quantity of 10 must never permit successful reservations exceeding 10 units.
Objective:
Introduce asynchronous communication between independent services.
3.1 Kafka infrastructure
Configure:

* Kafka topics
* Partitions
* Consumer groups
* Producers
* Consumers
* Retry strategy
* Dead-letter topics

Use versioned event contracts.
Suggested topics:
goflow.order.events.v1
goflow.inventory.events.v1
goflow.payment.events.v1
goflow.notification.events.v1
goflow.dead-letter.v1
3.2 Event structure
Every event must contain:

* EventID
* EventType
* EventVersion
* AggregateID
* AggregateType
* CorrelationID
* CausationID
* Timestamp
* Producer
* Payload

Use a consistent envelope.
3.3 Initial event definitions
Implement:
OrderCreated
InventoryReserved
InventoryReservationFailed
InventoryReleased
InventoryConfirmed
PaymentRequested
PaymentSucceeded
PaymentFailed
OrderConfirmed
OrderFailed
NotificationRequested
NotificationSent
NotificationFailed
Define schemas and compatibility rules.
3.4 Transactional outbox
Implement the transactional outbox pattern.
The business database update and outbox record must be committed atomically.
A background publisher reads pending outbox records and publishes them to Kafka.
Requirements:

* Reliable publishing
* Retry after temporary failure
* Duplicate publication tolerance
* Publish status tracking
* Backoff
* Crash recovery
* Outbox cleanup policy

Never assume Kafka and MongoDB share one atomic transaction.
3.5 Inbox and consumer idempotency
Implement an inbox or equivalent durable deduplication mechanism.
Requirements:

* Detect duplicate event IDs.
* Prevent duplicate business effects.
* Persist consumer processing state.
* Handle process crashes.
* Ensure event processing is safe on retry.

3.6 Ordering
Define ordering requirements.
Use appropriate Kafka partition keys, such as aggregate or order ID.
Do not assume global ordering across topics or partitions.
3.7 Retry and dead-letter processing
Implement:

* Transient failure retry
* Exponential backoff
* Maximum attempts
* Dead-letter handling
* Failure metadata
* Replay mechanism

Do not endlessly retry permanent business failures.
3.8 Tests
Test:

* Event serialization
* Schema validation
* Publishing
* Consuming
* Duplicate event delivery
* Outbox recovery
* Consumer crash recovery
* Retry exhaustion
* Dead-letter handling

Phase 3 acceptance

* Services communicate through Kafka.
* Outbox events survive service restarts.
* Duplicate events do not duplicate business operations.
* Dead-letter handling works.
* Event schemas are documented.

Objective:
Implement the complete distributed order-processing transaction.
4.1 Payment Service
Create a payment domain.
Payment fields:

* PaymentID
* OrderID
* CustomerID
* Amount
* Currency
* Status
* ProviderReference
* IdempotencyKey
* CreatedAt
* UpdatedAt

Payment states:

* PENDING
* AUTHORIZED
* SUCCEEDED
* FAILED
* REFUNDED

4.2 Payment APIs
POST /api/v1/payments
GET /api/v1/payments/{id}
GET /api/v1/payments/order/{orderID}
4.3 Payment provider abstraction
Create a payment provider interface.
Implement a deterministic simulated provider.
Support configurable scenarios:

* Successful payment
* Declined payment
* Temporary provider failure
* Timeout
* Unknown result requiring reconciliation

The simulator must be testable and must not depend on random outcomes for deterministic test cases.
4.4 Saga orchestration
Implement an orchestration-based Saga.
The Order Service or a clearly defined orchestration component owns the workflow state.
Workflow:

1. OrderCreated.
2. Request inventory reservation.
3. Wait for inventory result.
4. If reservation fails, mark order rejected.
5. If reservation succeeds, request payment.
6. If payment succeeds, confirm inventory.
7. Mark order confirmed.
8. If payment fails, release inventory.
9. Mark order failed.

Define timeouts, retries and recovery behavior.
4.5 Compensation
Implement compensating actions.
Examples:
Payment failure:

* Release inventory.
* Mark order failed.

Payment timeout:

* Do not assume payment failed.
* Query or reconcile provider state.
* Avoid duplicate charging.

Inventory confirmation failure after payment:

* Trigger a recovery workflow.
* Reconcile payment and inventory.
* Apply an appropriate compensation, such as refund, if payment has succeeded and the inventory reservation cannot be completed.

Every compensation must be idempotent.
4.6 Saga persistence
Persist:

* Saga ID
* Order ID
* Current step
* Workflow status
* Retry count
* Last error
* Correlation ID
* Created timestamp
* Updated timestamp

Saga state must survive restarts.
Implement recovery of unfinished workflows.
4.7 Payment reconciliation
Implement a reconciliation process for payments stuck in ambiguous states.
Identify:

* Pending payments
* Timed-out payments
* Provider-unknown results
* Inconsistent order/payment states

Do not blindly retry potentially successful financial operations.
4.8 Tests
Test:

* Successful complete order
* Inventory rejection
* Payment rejection
* Payment timeout
* Duplicate payment request
* Duplicate events
* Compensation
* Service restart during Saga
* Saga recovery
* Reconciliation

Phase 4 acceptance
Demonstrate successful and failed end-to-end transaction workflows.
Verify that payment and inventory states remain consistent after failures.
Objective:
Implement asynchronous notification processing.
5.1 Notification channels
Design an extensible notification architecture.
Initial channels:

* Email
* In-app notification

Use provider interfaces so additional channels can be added later.
5.2 Notification triggers
Support:

* Order confirmed
* Order rejected
* Payment successful
* Payment failed
* Order cancelled

5.3 Notification domain
Fields:

* NotificationID
* CustomerID
* OrderID
* EventID
* Channel
* TemplateID
* Status
* AttemptCount
* CreatedAt
* UpdatedAt

Statuses:

* PENDING
* PROCESSING
* SENT
* FAILED

5.4 Notification processing
Implement:

* Kafka event consumption
* Template rendering
* Customer destination validation
* Notification persistence
* Duplicate prevention
* Retry handling
* Failure tracking
* Dead-letter handling

5.5 Template management
Create templates for:

* Order confirmation
* Order failure
* Payment success
* Payment failure

Use clear separation between templates and notification delivery logic.
5.6 Provider implementation
Create a local email provider for development.
It may record rendered messages locally or in a database.
Do not claim real-world delivery unless a real provider confirms it.
5.7 Tests
Test:

* Event consumption
* Template rendering
* Duplicate prevention
* Retry
* Failed provider
* Notification persistence
* Invalid destination
* Recovery after restart

Phase 5 acceptance
Every eligible business event can generate the correct notification record.
Duplicate events must not produce duplicate notifications.
Objective:
Improve performance without sacrificing correctness.
6.1 Redis integration
Use Redis for:

* Product read caching
* Selected frequently accessed read models
* Rate limiting
* Temporary operational coordination where justified

Do not use Redis as the authoritative order, payment or inventory database.
6.2 Cache architecture
Implement:

* Cache-aside strategy
* TTL
* Cache invalidation
* Cache miss handling
* Redis connection recovery
* Safe serialization

6.3 Cache consistency
Define invalidation rules.
Examples:
Product updated:

* Invalidate product cache.

Inventory changed:

* Invalidate inventory read cache.

Order state changed:

* Invalidate relevant order cache.

Do not serve stale inventory data as proof that a reservation can succeed.
The Inventory Service database remains authoritative.
6.4 Rate limiting
Implement gateway rate limiting.
Support:

* Configurable request limits
* Per-client limits
* IP-based limits where appropriate
* Appropriate HTTP 429 responses
* Retry-After headers
* Redis-backed coordination

Handle Redis unavailability according to an explicit fail-open or fail-closed policy for each endpoint category.
6.5 Performance improvements
Evaluate:

* Database indexes
* Connection pools
* Query efficiency
* Serialization costs
* HTTP timeouts
* Kafka batch settings
* Consumer concurrency
* Cache hit ratio

Avoid speculative optimization.
Benchmark before and after important changes.
6.6 Tests
Test:

* Cache hit
* Cache miss
* Cache invalidation
* Redis unavailable
* Rate limit
* Concurrent requests
* Stale cache scenarios

Phase 6 acceptance
Redis integration works.
Caching improves measured read performance.
Inventory correctness remains independent of cached data.
Rate limiting works across gateway instances.
Objective:
Bring the platform to a serious production-oriented engineering standard.
7.1 Authentication
Implement a suitable authentication mechanism.
Use:

* Secure password hashing, if local account authentication is implemented
* Short-lived access tokens
* Refresh-token handling where applicable
* Token validation
* Token expiration
* Secure configuration

Do not hardcode secrets.
7.2 Authorization
Implement role-based authorization.
Example roles:

* CUSTOMER
* ADMIN
* SERVICE

Customers must not access another customer's private orders or payment records.
Service-to-service operations must use an explicit trust and authentication model.
7.3 Security controls
Implement:

* Input validation
* Request size limits
* Timeouts
* Secure headers
* Rate limiting
* CORS policy
* Secret management conventions
* Error information minimization
* Dependency vulnerability checks

Avoid storing sensitive payment credentials.
7.4 OpenTelemetry
Add:

* Distributed tracing
* Trace context propagation
* Service spans
* Kafka producer spans
* Kafka consumer spans
* Database operation instrumentation

Ensure correlation across the complete order workflow.
7.5 Prometheus metrics
Expose meaningful metrics.
Examples:

* HTTP request count
* HTTP latency
* HTTP error rate
* Order creation count
* Order success/failure count
* Inventory reservation failures
* Payment success/failure
* Kafka consumer lag
* Outbox backlog
* Retry count
* Dead-letter count
* Notification failures
* Cache hit ratio

Avoid high-cardinality labels containing user IDs, order IDs or other unique identifiers.
7.6 Grafana
Create dashboards for:

1. Platform overview
2. API Gateway
3. Order Service
4. Inventory Service
5. Payment Service
6. Kafka
7. Notification Service
8. Redis

7.7 Health checks
Differentiate:

* Liveness
* Readiness
* Dependency health

A temporarily unavailable optional dependency should not automatically cause unnecessary service restart loops.
7.8 Reliability
Implement:

* Graceful shutdown
* Context cancellation
* Retry budgets
* Bounded retries
* Circuit breakers where appropriate
* Dependency timeouts
* Backpressure
* Recovery procedures
* Dead-letter monitoring

Avoid retry storms.
7.9 Security and reliability tests
Test:

* Invalid authentication
* Expired tokens
* Unauthorized access
* Cross-customer access
* Rate limiting
* Dependency failure
* Kafka failure
* Redis failure
* MongoDB failure
* Graceful shutdown
* Trace propagation

Phase 7 acceptance

* Authentication and authorization work.
* Security controls are tested.
* Metrics are available.
* Distributed traces are available.
* Dashboards work.
* Failure behavior is documented.
* Sensitive data is not exposed in logs.

Objective:
Verify the complete platform under realistic workloads and failure conditions.
8.1 End-to-end testing
Test the complete customer workflow.
Scenario A: Successful order
Customer creates order.
Inventory reserves stock.
Payment succeeds.
Inventory confirms.
Order becomes confirmed.
Notification is recorded.
Scenario B: Insufficient inventory
Order is submitted.
Inventory reservation fails.
Order becomes rejected.
No payment is charged.
Scenario C: Payment failure
Order is submitted.
Inventory reserves stock.
Payment fails.
Inventory is released.
Order becomes failed.
Scenario D: Duplicate submission
Client sends the same order twice using the same idempotency key.
Only one logical order is created.
Scenario E: Service restart
Restart a service during an active workflow.
Verify recovery without losing business state.
8.2 Concurrency testing
Simulate multiple customers attempting to purchase the same limited inventory.
Verify:

* No overselling.
* No negative stock.
* No double reservation.
* No inconsistent payment records.
* No duplicate order creation.

8.3 Load testing
Use a suitable tool such as k6.
Create realistic workload profiles:

* Normal traffic
* Sustained traffic
* Sudden traffic spike
* High concurrency
* Read-heavy workload
* Order-heavy workload

Measure:

* Requests per second
* p50 latency
* p95 latency
* p99 latency
* Error rate
* Resource utilization
* Kafka lag
* Database performance

Do not invent performance numbers.
Establish measured baselines and document hardware and test conditions.
8.4 Fault injection
Simulate:

* MongoDB temporarily unavailable
* Kafka broker unavailable
* Redis unavailable
* Payment provider timeout
* Consumer crash
* Gateway restart
* Network delay
* Duplicate message delivery
* Delayed event delivery

Verify system recovery.
8.5 Data consistency testing
Verify:

* Order and payment consistency
* Reservation and inventory consistency
* Saga state consistency
* Outbox delivery
* Inbox deduplication
* Event replay
* Compensation behavior

8.6 Failure recovery
Document recovery procedures.
Verify that:

* Unfinished Sagas can resume.
* Outbox records are eventually published.
* Dead-letter messages can be investigated and replayed safely.
* Stuck reservations are reconciled.
* Ambiguous payments are reconciled.

Phase 8 acceptance
All critical end-to-end workflows pass.
Concurrency tests demonstrate no overselling.
Failure injection produces predictable and recoverable outcomes.
Publish actual benchmark and test results.
Objective:
Deliver GoFlow as a complete, professionally documented engineering project.
9.1 Documentation
Create:
README.md
docs/ARCHITECTURE.md
docs/SYSTEM_DESIGN.md
docs/DATABASE_DESIGN.md
docs/API_REFERENCE.md
docs/EVENT_CATALOG.md
docs/SAGA_WORKFLOW.md
docs/SECURITY.md
docs/OBSERVABILITY.md
docs/TESTING.md
docs/DEPLOYMENT.md
docs/FAILURE_RECOVERY.md
docs/TRADEOFFS.md
9.2 Architecture documentation
Include:

* High-level architecture
* Service responsibility matrix
* Communication patterns
* Database ownership
* Kafka event flow
* Saga workflow
* Outbox pattern
* Inbox pattern
* Idempotency design
* Inventory concurrency strategy
* Failure recovery design

Create Mermaid diagrams where appropriate.
9.3 API documentation
Ensure OpenAPI specifications match the actual implementation.
Document:

* Endpoints
* Request schemas
* Response schemas
* Authentication
* Authorization
* Error codes
* Pagination
* Idempotency behavior

9.4 Deployment documentation
Document:

* Prerequisites
* Environment variables
* Local Docker Compose
* Service startup
* Database initialization
* Kafka topic setup
* Test execution
* Monitoring
* Troubleshooting

9.5 CI/CD
Finalize GitHub Actions.
Pipeline should include:

1. Formatting checks
2. Go vet
3. Linting
4. Unit tests
5. Integration tests
6. Race detection where feasible
7. Build
8. Container image build
9. Dependency/security scanning

Do not publish production artifacts automatically without appropriate credentials and release controls.
9.6 Release management
Prepare:

* Version v1.0.0
* Release notes
* Git tag
* Changelog
* Container image instructions
* License
* Final architecture documentation

Use a suitable open-source license, such as MIT, unless the repository already specifies another license.
9.7 Final project acceptance
GoFlow v1.0.0 is complete only when:

* All five application services exist.
* Every service can run independently.
* Service databases are isolated.
* Gateway routing works.
* Order creation works.
* Inventory reservation is concurrency-safe.
* No overselling is demonstrated.
* Kafka event communication works.
* Outbox and inbox patterns work.
* Payment simulation works.
* Saga orchestration works.
* Compensation works.
* Notification processing works.
* Redis caching works.
* Rate limiting works.
* Authentication and authorization work.
* Observability is implemented.
* Monitoring dashboards work.
* Integration tests pass.
* End-to-end tests pass.
* Load tests have actual results.
* Fault-injection tests have actual results.
* Documentation is complete.
* CI passes.
* v1.0.0 release is prepared.

PART 7 — GLOBAL ENGINEERING RULES
These rules apply to every phase.
Rule 1: Inspect before modifying
Before changing any file:

* Inspect the repository.
* Understand the existing architecture.
* Identify dependencies.
* Identify completed functionality.
* Preserve working implementation.

Never assume that a file is empty or that an implementation is missing.
Rule 2: No fake implementation
Never:

* Return hardcoded success responses.
* Simulate database persistence using in-memory maps in production code.
* Claim Kafka publishing succeeded without confirming the result.
* Claim tests passed without running them.
* Hide failing tests.
* Leave critical TODO placeholders.
* Mark unimplemented functionality complete.

Mocks are permitted in appropriate unit tests.
Rule 3: Production-oriented code
Use:

* Context-aware operations.
* Explicit error handling.
* Proper resource cleanup.
* Bounded retries.
* Clear interfaces.
* Database indexes.
* Atomic updates.
* Idempotent operations.
* Structured logging.
* Configuration validation.

Avoid:

* Overengineering.
* Unnecessary design patterns.
* Excessive abstractions.
* Giant files.
* Circular dependencies.
* Shared database ownership.
* Unbounded goroutines.
* Unbounded retries.

Rule 4: Distributed systems correctness
Understand and explicitly document:

* At-least-once message delivery.
* Duplicate event handling.
* Eventual consistency.
* Transactional outbox.
* Inbox deduplication.
* Idempotency.
* Saga compensation.
* Message ordering.
* Consumer recovery.
* Database transaction limitations.

Do not claim end-to-end exactly-once processing simply because Kafka supports idempotent producers or transactions.
Rule 5: Verify every phase
For every phase:

1. Inspect current implementation.
2. Identify required changes.
3. Prepare an implementation plan.
4. Implement one logical component at a time.
5. Format code.
6. Run unit tests.
7. Run relevant integration tests.
8. Run static analysis.
9. Inspect logs.
10. Fix defects.
11. Update documentation.
12. Produce a phase report.

Do not proceed if critical acceptance criteria fail.
Rule 6: Protect existing work
Never delete or replace:

* Working business logic
* Existing tests
* Existing configuration
* User data
* Existing documentation

without understanding the impact.
Never reset Git history or perform destructive cleanup without explicit authorization.
Rule 7: Honest reporting
At the end of each phase, provide:

* Implemented features
* Modified files
* Added files
* Commands executed
* Test results
* Actual coverage where available
* Known defects
* Remaining limitations
* Acceptance criteria status

Use these statuses:
PASS
CONDITIONAL PASS
FAIL
NOT TESTED
A phase cannot be marked PASS if critical tests have not been executed.
PART 8 — FINAL ENGINEERING REVIEW
After Phase 9, conduct a complete engineering review.
Review the platform across these dimensions:

1. Architecture quality
2. Go code quality
3. Service isolation
4. Database design
5. API design
6. Kafka reliability
7. Event consistency
8. Inventory correctness
9. Saga correctness
10. Payment idempotency
11. Notification reliability
12. Security
13. Observability
14. Performance
15. Test quality
16. Deployment
17. Documentation

Identify architectural weaknesses.
Fix critical and high-priority defects before declaring the project complete.
Do not introduce unnecessary rewrites merely to make the architecture look sophisticated.
Provide a final engineering scorecard with evidence.
PART 9 — FINAL DELIVERABLES
The final repository must contain:

1. Complete Go source code.
2. Five independently runnable services.
3. Docker Compose infrastructure.
4. MongoDB service databases.
5. Kafka event infrastructure.
6. Redis integration.
7. OpenAPI specifications.
8. Event schemas.
9. Unit tests.
10. Integration tests.
11. End-to-end tests.
12. Concurrency tests.
13. Load testing scripts.
14. Fault-injection tests.
15. GitHub Actions workflows.
16. Prometheus configuration.
17. Grafana dashboards.
18. OpenTelemetry integration.
19. Complete technical documentation.
20. v1.0.0 release preparation.

The final README must explain:

* What GoFlow is.
* Why the architecture was selected.
* How the services communicate.
* How to run the project.
* How to execute tests.
* How to inspect Kafka events.
* How to monitor services.
* How the Saga works.
* How the system handles failures.

PART 10 — HOW TO START
Start with Phase 0.
Your first response must contain:

1. Repository inspection findings.
2. Current repository state.
3. Existing implementation inventory.
4. Architecture assessment.
5. Identified technical risks.
6. Proposed Phase 0 implementation plan.
7. Files that will be created or modified.

Do not generate the entire repository in one response.
Do not jump to Phase 1.
Do not start implementing all phases simultaneously.
Implement Phase 0 completely and verify it.
Then proceed to Phase 1.
Continue sequentially until Phase 9.
Maintain a project progress document:
docs/PROJECT_STATUS.md
Update it after every phase with:

* Current phase
* Completed work
* Test evidence
* Outstanding issues
* Acceptance status
* Next phase

At every stage, retain enough project context in the repository that another AI coding agent can continue the work without relying on hidden conversation history.
FINAL DIRECTIVE
Build GoFlow as a cohesive distributed system, not as five disconnected HTTP applications.
The most important engineering outcomes are:

1. Correctness under concurrency.
2. Reliable asynchronous event processing.
3. Safe distributed transaction orchestration.
4. No inventory overselling.
5. Reliable idempotency.
6. Recovery from partial failures.
7. Clear service boundaries.
8. Verifiable automated testing.
9. Professional documentation.

Do not sacrifice correctness for speed.
Do not claim production readiness simply because Docker Compose starts.
Deliver a thoroughly tested, production-oriented GoFlow v1.0.0 with documented limitations and measurable evidence.
BEGIN WITH PHASE 0 REPOSITORY INSPECTION.
