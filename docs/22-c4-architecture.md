# C4 아키텍처 모델

이 문서는 현재까지 구현한 클릭 과금 서버와 목표 아키텍처를 C4 모델로 정리한다.

범위:

- 동기 클릭 과금
- DB 원장과 reconciliation
- Outbox
- CDC/Debezium 기반 Kafka 발행
- Kafka consumer 기반 분석 read model
- Async Shadow Billing
- 이후 Budget Reservation 확장 지점

## Level 1: System Context

```mermaid
C4Context
    title Click House - System Context

    Person(viewer, "블로그 방문자", "블로그 페이지에서 배너 광고를 보고 클릭한다.")
    Person(advertiser, "광고주/운영자", "광고를 충전하고 과금/집계 결과를 확인한다.")

    System(clickHouse, "Click House", "블로그 배너 광고 노출, 클릭 과금, 이벤트 집계, 비동기 과금 학습 시스템")

    System_Ext(blog, "Blog Platform", "배너 광고 노출 요청과 클릭 redirect를 발생시킨다.")
    System_Ext(kafka, "Kafka", "Outbox CDC 이벤트와 분석/Shadow Billing 이벤트 스트림")
    System_Ext(debezium, "Debezium Connect", "PostgreSQL WAL을 읽어 outbox 이벤트를 Kafka로 발행한다.")
    System_Ext(clickhouseDb, "ClickHouse Analytics", "대용량 이벤트 분석 저장소. 아직 구현 전 목표 컴포넌트")

    Rel(viewer, blog, "방문/클릭")
    Rel(blog, clickHouse, "광고 노출 요청, 클릭 추적 요청", "HTTP")
    Rel(advertiser, clickHouse, "광고/예산/리포트 관리", "HTTP/Admin API")
    Rel(clickHouse, kafka, "Kafka consumer로 이벤트 소비", "Kafka")
    Rel(debezium, kafka, "outbox event 발행", "Kafka")
    Rel(clickHouse, clickhouseDb, "향후 분석 적재", "Batch/Stream")
```

## Level 2: Container

```mermaid
C4Container
    title Click House - Container Diagram

    Person(viewer, "블로그 방문자", "광고를 클릭한다.")
    Person(advertiser, "광고주/운영자", "광고와 예산을 관리한다.")

    System_Boundary(system, "Click House") {
        Container(app, "Click House Application", "Spring Boot", "클릭 과금, reconciliation, outbox 저장, Kafka consumer, shadow billing")
        ContainerDb(oltp, "OLTP Database", "PostgreSQL / H2 Local", "광고, 클릭, 원장, outbox, read model, shadow state")
        Container(connect, "Debezium Connect", "Kafka Connect + Debezium", "outbox_events 변경을 WAL에서 읽어 Kafka topic으로 라우팅")
        Container(kafka, "Kafka", "Kafka Broker", "click-billed-events, click-billing-requested-events")
        ContainerDb(analytics, "Analytics Store", "ClickHouse", "대량 노출/클릭 분석 저장소. 목표 구성")
    }

    System_Ext(blog, "Blog Platform", "배너 광고 지면")

    Rel(viewer, blog, "방문/클릭")
    Rel(blog, app, "클릭 추적 요청", "HTTP")
    Rel(advertiser, app, "관리 요청", "HTTP")

    Rel(app, oltp, "광고/클릭/원장/outbox 저장", "JDBC Transaction")
    Rel(connect, oltp, "WAL 읽기", "CDC")
    Rel(connect, kafka, "outbox event publish", "Kafka")
    Rel(app, kafka, "분석/Shadow 이벤트 consume", "Kafka Consumer")
    Rel(app, analytics, "향후 분석 적재", "Stream/Batch")
```

## Level 3: Application Components

```mermaid
C4Component
    title Click House Application - Component Diagram

    Container_Boundary(app, "Click House Application") {
        Component(clickBilling, "ClickBillingService", "Spring Service", "동기 클릭 과금 기준 모델. 멱등성, 조건부 잔액 차감, 원장 기록")
        Component(reconciliation, "BillingReconciliationService", "Spring Service", "잔액, 원장, 클릭 상태 정합성 검증")
        Component(outboxRepo, "OutboxEventRepository", "Repository", "outbox_events row와 CDC용 message_json 저장")
        Component(kafkaSender, "KafkaOutboxEventSender", "Optional Sender", "Polling fallback용 Kafka sender")
        Component(outboxRelay, "OutboxEventRelay", "Optional Polling Relay", "PENDING/FAILED outbox event를 sender로 전달. CDC 전환 후 fallback")
        Component(clickBilledProjection, "ClickBilledEventProjectionService", "Spring Service", "CLICK_BILLED 이벤트를 분석 read model에 멱등 반영")
        Component(shadowBilling, "AsyncShadowBillingService", "Spring Service", "CLICK_BILLING_REQUESTED 이벤트로 비동기 과금 결과를 shadow 계산")
        Component(clickBilledListener, "ClickBilledKafkaListener", "Kafka Listener", "click-billed-events 소비")
        Component(shadowListener, "AsyncShadowBillingKafkaListener", "Kafka Listener", "click-billing-requested-events 소비")
    }

    ContainerDb(oltp, "OLTP Database", "PostgreSQL/H2", "ads, ad_clicks, billing_ledger, outbox_events, processed_kafka_messages, read models")
    Container(kafka, "Kafka", "Kafka Broker", "이벤트 스트림")
    Container(connect, "Debezium Connect", "CDC", "outbox_events 변경을 Kafka로 발행")

    Rel(clickBilling, oltp, "ad_clicks insert, ads conditional update, billing_ledger insert", "JDBC")
    Rel(clickBilling, outboxRepo, "CLICK_BILLING_REQUESTED / CLICK_BILLED 저장")
    Rel(outboxRepo, oltp, "outbox_events insert", "JDBC")
    Rel(connect, oltp, "outbox_events WAL read", "CDC")
    Rel(connect, kafka, "message_json publish", "Kafka")

    Rel(clickBilledListener, kafka, "CLICK_BILLED consume")
    Rel(clickBilledListener, clickBilledProjection, "project(message)")
    Rel(clickBilledProjection, oltp, "processed_kafka_messages, ad_billing_summary update", "JDBC")

    Rel(shadowListener, kafka, "CLICK_BILLING_REQUESTED consume")
    Rel(shadowListener, shadowBilling, "project(message)")
    Rel(shadowBilling, oltp, "async_shadow_ad_state, async_shadow_billing_results update", "JDBC")

    Rel(reconciliation, oltp, "원장/잔액/클릭 상태 검증", "JDBC")
    Rel(outboxRelay, outboxRepo, "fallback polling")
    Rel(outboxRelay, kafkaSender, "send(event)")
    Rel(kafkaSender, kafka, "fallback publish", "Kafka")
```

## Dynamic: Click Billing With CDC Outbox

```mermaid
sequenceDiagram
    participant Blog as Blog Platform
    participant Billing as ClickBillingService
    participant DB as OLTP DB
    participant Debezium as Debezium Connect
    participant Kafka as Kafka
    participant Analytics as ClickBilled Projection
    participant Shadow as Async Shadow Billing

    Blog->>Billing: click tracking request
    Billing->>DB: begin transaction
    Billing->>DB: insert ad_clicks PENDING
    Billing->>DB: insert outbox CLICK_BILLING_REQUESTED
    Billing->>DB: conditional debit ads balance

    alt budget available
        Billing->>DB: insert CLICK_DEBIT billing_ledger
        Billing->>DB: insert outbox CLICK_BILLED
        Billing->>DB: update ad_clicks BILLED
    else budget exhausted
        Billing->>DB: update ad_clicks REJECTED_BUDGET_EXHAUSTED
    end

    Billing->>DB: commit
    Billing-->>Blog: redirect result

    Debezium->>DB: read committed outbox rows from WAL
    Debezium->>Kafka: publish CLICK_BILLING_REQUESTED
    Debezium->>Kafka: publish CLICK_BILLED if exists

    Kafka->>Shadow: consume CLICK_BILLING_REQUESTED
    Shadow->>DB: idempotency check and shadow result upsert

    Kafka->>Analytics: consume CLICK_BILLED
    Analytics->>DB: idempotency check and ad_billing_summary update
```

## Dynamic: Duplicate Kafka Message Handling

```mermaid
sequenceDiagram
    participant Kafka as Kafka
    participant Consumer as Kafka Consumer Service
    participant DB as OLTP DB

    Kafka->>Consumer: same outboxEventId message
    Consumer->>DB: insert processed_kafka_messages(message_id)
    DB-->>Consumer: success
    Consumer->>DB: update read model

    Kafka->>Consumer: same outboxEventId redelivered
    Consumer->>DB: insert processed_kafka_messages(message_id)
    DB-->>Consumer: duplicate key
    Consumer-->>Kafka: skip read model update
```

## Deployment View: Local CDC Profile

```mermaid
flowchart LR
    subgraph Local["Local Docker / JVM"]
        App["Spring Boot App<br/>profile: cdc"]
        Pg["PostgreSQL<br/>wal_level=logical"]
        Kafka["Kafka"]
        Connect["Debezium Connect"]
    end

    App -->|"JDBC"| Pg
    Connect -->|"WAL / pgoutput"| Pg
    Connect -->|"publish"| Kafka
    App -->|"consume"| Kafka
```

실행 흐름:

```bash
docker compose up -d postgres kafka connect
curl -X POST http://localhost:8083/connectors \
  -H "Content-Type: application/json" \
  --data @infra/debezium/outbox-connector.json
./gradlew bootRun --args='--spring.profiles.active=cdc'
```

## 설계 메모

- `billing_ledger`가 정산 기준 원장이다.
- `ad_billing_summary`는 분석/조회용 read model이다.
- `async_shadow_billing_results`는 실제 과금이 아니라 비동기 과금 실험 결과다.
- CDC 방식에서는 앱이 Kafka publish를 직접 하지 않는다.
- polling relay와 `KafkaOutboxEventSender`는 fallback/학습용으로 남겨둔다.
- 다음 확장 지점은 `central_ad_wallet`과 `budget_reservations`를 추가하는 Budget Reservation이다.
