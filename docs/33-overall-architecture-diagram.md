# 전체 아키텍처 설명 그림

이 문서는 블로그 배너 광고 클릭 집계/과금 서버의 목표 아키텍처를 한눈에 보기 위한 지도다.

핵심 목표는 세 가지다.

- 노출 경로는 매우 빠르게 처리한다.
- 클릭 과금은 트랜잭션과 멱등성으로 보호한다.
- 로그와 분석은 Kafka, ClickHouse로 비동기 확장한다.

## 한 장 요약

```mermaid
flowchart LR
    subgraph Client["사용자와 블로그"]
        User["사용자"]
        Blog["블로그 페이지<br/>배너 광고 슬롯"]
    end

    subgraph Serving["Ad Serving Plane"]
        AdServer["Ad Server<br/>노출 선택<br/>클릭 수집<br/>Outbox 저장"]
        Redis["Redis<br/>활성 광고 후보<br/>노출 균등화 카운터<br/>rate limit counter"]
    end

    subgraph Oltp["정합성 저장소"]
        Pg["PostgreSQL OLTP<br/>ads<br/>ad_clicks<br/>billing_ledger<br/>outbox_events<br/>processed_kafka_messages"]
    end

    subgraph Eventing["Event Streaming Plane"]
        CDC["Debezium CDC<br/>PostgreSQL WAL 읽기"]
        Kafka["Kafka<br/>click-billing-requested-events<br/>click-billed-events<br/>exposure-events<br/>abuse-signal-events"]
    end

    subgraph Workers["비동기 처리"]
        BillingWorker["Billing Worker<br/>멱등성 확인<br/>잔액 차감<br/>원장 기록<br/>결과 이벤트 저장"]
        StreamWorker["Kafka Streams<br/>실시간 집계<br/>어뷰징 신호<br/>노출 피드백"]
        AnalyticsSink["Analytics Sink<br/>대용량 로그 적재"]
    end

    subgraph Analytics["분석과 운영"]
        ClickHouse["ClickHouse<br/>노출 로그<br/>클릭 로그<br/>리포트 집계"]
        Admin["Admin Dashboard<br/>광고 충전<br/>잔액 조회<br/>리포트"]
        Reconcile["Reconciliation Job<br/>잔액과 원장 검증<br/>불일치 탐지"]
    end

    User -->|"page view"| Blog
    Blog -->|"ad request"| AdServer
    AdServer -->|"active ads and counters"| Redis
    AdServer -->|"creative and click url"| Blog
    User -->|"click"| AdServer

    AdServer -->|"TX A<br/>click row + outbox row"| Pg
    Pg -->|"committed WAL"| CDC
    CDC -->|"publish outbox message"| Kafka

    Kafka -->|"CLICK_BILLING_REQUESTED"| BillingWorker
    BillingWorker -->|"TX B<br/>processed message + debit + ledger + result outbox"| Pg

    Kafka -->|"events"| StreamWorker
    StreamWorker -->|"fairness feedback<br/>abuse counters"| Redis
    Kafka -->|"raw events"| AnalyticsSink
    AnalyticsSink -->|"append logs"| ClickHouse

    Admin -->|"manage ads and budget"| Pg
    Admin -->|"read reports"| ClickHouse
    Reconcile -->|"audit source of truth"| Pg
```

이 그림에서 가장 중요한 분리는 `빠른 노출 경로`와 `돈이 움직이는 과금 경로`다.

노출은 Redis를 보고 빠르게 광고를 고른다. 하지만 Redis는 돈의 최종 원장이 아니다. 클릭으로 실제 돈을 차감할 때는 PostgreSQL 트랜잭션, 원장, 멱등성 테이블을 기준으로 처리한다.

## 요청 흐름 1: 광고 노출

```mermaid
flowchart TD
    A["블로그 페이지가 광고 요청"] --> B["Ad Server"]
    B --> C["Redis에서 활성 광고 후보 조회"]
    C --> D["노출 목표 대비 부족한 광고 우선 선택"]
    D --> E["선택된 광고 creative 반환"]
    E --> F["Redis 노출 카운터 증가"]
    F --> G["노출 이벤트를 Kafka 또는 로그 버퍼로 비동기 기록"]
    G --> H["ClickHouse에 적재되어 리포트에 사용"]
```

노출 균등화는 Redis에서 빠르게 계산한다.

- 활성 광고 집합을 Redis에 둔다.
- 광고별 최근 노출 카운터를 Redis에 둔다.
- 요청 시 `목표 노출 비율`과 `실제 노출 비율`의 차이를 보고 부족한 광고를 우선 선택한다.
- 선택 직후 Redis 카운터를 증가시켜 다음 요청에 반영한다.

주의할 점은 Redis 카운터가 완벽한 회계 장부가 아니라는 것이다. Redis는 빠른 선택을 위한 근사 상태이고, 장기 분석과 정산 기준은 Kafka/ClickHouse/PostgreSQL에 남긴 이벤트와 원장을 사용한다.

## 요청 흐름 2: 클릭 수집과 비동기 과금

```mermaid
sequenceDiagram
    participant User as 사용자
    participant AdServer as Ad Server
    participant Pg as PostgreSQL
    participant CDC as Debezium CDC
    participant Kafka as Kafka
    participant Worker as Billing Worker
    participant CH as ClickHouse

    User->>AdServer: 광고 클릭
    AdServer->>Pg: TX A 시작
    AdServer->>Pg: ad_clicks insert
    AdServer->>Pg: outbox_events insert CLICK_BILLING_REQUESTED
    AdServer->>Pg: TX A commit
    AdServer-->>User: 광고 랜딩 페이지로 redirect

    Pg-->>CDC: committed WAL
    CDC->>Kafka: CLICK_BILLING_REQUESTED 발행

    Kafka->>Worker: message consume
    Worker->>Pg: TX B 시작
    Worker->>Pg: processed_kafka_messages insert
    Worker->>Pg: 잔액 조건부 차감
    Worker->>Pg: billing_ledger insert
    Worker->>Pg: outbox_events insert CLICK_BILLED 또는 CLICK_BILLING_REJECTED
    Worker->>Pg: TX B commit
    Worker-->>Kafka: offset commit

    CDC->>Kafka: 결과 이벤트 발행
    Kafka->>CH: 클릭/과금 로그 적재
```

비동기 과금에서 Ad Server는 클릭을 받자마자 돈을 차감하지 않는다. Ad Server는 `클릭이 발생했고 과금이 필요하다`는 사실을 DB 트랜잭션 안에 저장한다. 이때 `ad_clicks`와 `outbox_events`가 같은 트랜잭션으로 묶인다.

실제 돈을 움직이는 주체는 Billing Worker다. Worker는 Kafka 메시지를 받아 다음 작업을 하나의 DB 트랜잭션으로 처리한다.

- 같은 메시지를 이미 처리했는지 확인한다.
- 같은 클릭이 이미 과금됐는지 확인한다.
- 광고 잔액을 조건부로 차감한다.
- `billing_ledger`에 원장을 남긴다.
- 결과 이벤트를 outbox에 저장한다.
- DB commit 이후 Kafka offset을 commit한다.

## 트랜잭션 경계

```mermaid
flowchart LR
    subgraph TxA["TX A: 클릭 접수 트랜잭션"]
        A1["ad_clicks insert"]
        A2["outbox_events insert<br/>CLICK_BILLING_REQUESTED"]
    end

    subgraph KafkaPath["비동기 전달"]
        B1["Debezium CDC"]
        B2["Kafka topic"]
    end

    subgraph TxB["TX B: 과금 트랜잭션"]
        C1["processed_kafka_messages insert"]
        C2["ads balance conditional update"]
        C3["billing_ledger insert"]
        C4["outbox_events insert<br/>CLICK_BILLED or REJECTED"]
    end

    TxA -->|"DB commit 이후 WAL 공개"| KafkaPath
    KafkaPath -->|"consumer poll"| TxB
```

이 구조가 필요한 이유는 단순하다.

애플리케이션이 DB에 클릭을 저장한 뒤 Kafka 메시지를 직접 발행하면, DB commit과 Kafka publish 사이에 실패 지점이 생긴다. 반대로 Kafka를 먼저 발행하고 DB가 rollback되면 존재하지 않는 클릭에 대해 과금 Worker가 움직일 수 있다.

Transactional Outbox는 이 문제를 `DB에 저장된 committed row만 CDC가 발행한다`는 방식으로 해결한다.

## 저장소별 책임

| 구성 요소 | 책임 | 최종 원장 여부 |
| --- | --- | --- |
| PostgreSQL | 광고, 잔액, 클릭 상태, 과금 원장, outbox, consumer 멱등성 | 예 |
| Redis | 활성 광고 후보, 노출 균등화 카운터, rate limit, 어뷰징 임시 카운터 | 아니오 |
| Kafka | 이벤트 전달, 재처리, consumer 확장, 로그 기반 통합 | 아니오 |
| Debezium | PostgreSQL WAL을 읽어 outbox row를 Kafka로 발행 | 아니오 |
| Billing Worker | 비동기 과금 트랜잭션 수행 | 아니오 |
| ClickHouse | 대용량 노출/클릭/과금 분석과 리포트 | 아니오 |
| Kafka Streams | 실시간 집계, 어뷰징 신호, Redis 피드백 생성 | 아니오 |
| Reconciliation Job | 원장과 잔액 불일치 탐지, 복구 리포트 생성 | 검증자 |

돈의 기준은 항상 PostgreSQL의 `billing_ledger`와 잔액이다. ClickHouse나 Kafka Streams의 집계값은 리포트와 모니터링에는 유용하지만, 과금 정산의 최종 기준으로 쓰면 안 된다.

## Budget Reservation을 추가한 확장형 그림

빅테크급 트래픽에서는 모든 클릭이 하나의 광고 잔액 row를 직접 차감하면 hot row 병목이 생긴다. 이때 Budget Reservation을 추가한다.

```mermaid
flowchart LR
    Wallet["Central Wallet<br/>광고 전체 잔액"] -->|"reserve chunk"| Reservation["Budget Reservation<br/>worker 또는 partition 단위 예산 블록"]
    Reservation -->|"local debit"| BillingWorker["Billing Worker"]
    BillingWorker -->|"ledger append"| Ledger["billing_ledger"]
    Reservation -->|"low balance signal"| Kafka["Kafka"]
    Kafka -->|"pause or remove ad"| Redis["Redis active ad set"]
```

Reservation의 의미는 `전체 잔액에서 작은 예산 블록을 미리 떼어 worker에게 맡기는 것`이다. Worker는 매 클릭마다 중앙 잔액 row를 때리지 않고 자기 reservation 안에서 빠르게 차감한다.

이 구조에서 광고가 중단되는 흐름은 다음과 같다.

- 중앙 wallet 잔액이 부족하면 새 reservation 발급이 실패한다.
- worker의 reservation도 소진되면 더 이상 해당 광고를 과금하지 않는다.
- 광고 상태 변경 이벤트를 발행한다.
- Redis의 활성 광고 집합에서 해당 광고를 제거한다.
- 이미 진행 중인 클릭은 idempotency와 ledger 기준으로 처리한다.

## 어뷰징 방어 위치

```mermaid
flowchart TD
    Click["클릭 요청"] --> EdgeCheck["Ad Server 1차 검사<br/>서명<br/>중복 click id<br/>기본 rate limit"]
    EdgeCheck --> RedisLimit["Redis<br/>IP, user, ad 단위 짧은 윈도우 카운터"]
    RedisLimit --> Outbox["정상 후보만 click + outbox 저장"]
    Outbox --> Kafka["Kafka"]
    Kafka --> StreamFraud["Kafka Streams<br/>패턴 탐지<br/>급증 탐지<br/>반복 클릭 탐지"]
    StreamFraud --> RedisBlock["Redis 차단 목록<br/>감점 점수"]
    StreamFraud --> Review["운영 검토 큐<br/>감사 로그"]
```

어뷰징 방어는 한 곳에서 끝내기 어렵다.

- 요청 순간에는 Redis로 빠르게 막는다.
- Kafka Streams에서는 여러 이벤트를 묶어 패턴을 본다.
- 돈을 차감하는 Worker에서는 마지막으로 멱등성과 정책을 확인한다.
- 의심 이벤트는 감사 로그로 남겨 나중에 재정산할 수 있게 한다.

## 현재 구현과 목표 구조의 차이

현재 프로젝트는 학습 단계를 따라가기 위해 동기 과금 모델에서 시작했다.

현재 구현:

```text
Ad Server가 클릭 요청 안에서 잔액 차감
-> CLICK_BILLED outbox 저장
-> CDC 또는 polling relay로 Kafka 발행
-> consumer는 분석 read model 또는 shadow billing에 사용
```

목표 비동기 과금:

```text
Ad Server는 클릭과 CLICK_BILLING_REQUESTED만 저장
-> CDC가 Kafka로 발행
-> Billing Worker가 실제 잔액 차감과 원장 기록
-> CLICK_BILLED 또는 CLICK_BILLING_REJECTED 발행
-> 분석과 리포트는 ClickHouse로 적재
```

따라서 다음 구현 목표는 `ClickBillingService`에서 실제 차감 책임을 분리하고, Billing Worker가 `CLICK_BILLING_REQUESTED`를 소비해 과금을 수행하도록 옮기는 것이다.

## 장애 상황별 동작

| 장애 | 기대 동작 |
| --- | --- |
| Ad Server가 DB commit 전에 죽음 | click row와 outbox row가 함께 rollback된다. Kafka 메시지도 없다. |
| Ad Server가 DB commit 후 죽음 | outbox row는 committed 상태라 CDC가 나중에 Kafka로 발행한다. |
| Debezium이 잠시 중단됨 | PostgreSQL WAL 위치부터 재개한다. |
| Kafka 메시지가 중복 전달됨 | `processed_kafka_messages` unique key로 중복 처리하지 않는다. |
| Worker가 DB commit 후 offset commit 전에 죽음 | 메시지는 재전달되지만 DB 멱등성으로 no-op 처리된다. |
| ClickHouse 적재가 늦어짐 | 과금 원장은 PostgreSQL에 있으므로 정산은 유지된다. 리포트만 지연된다. |
| Redis 카운터가 유실됨 | 노출 균등화 정확도는 일시적으로 흔들리지만 돈의 원장은 손상되지 않는다. |

## 학습 순서에서의 위치

이 문서는 전체 지도를 보여준다. 세부 학습은 다음 순서로 보면 좋다.

1. `04-click-billing-transaction.md`: 단일 DB 트랜잭션으로 돈을 지키는 방법
2. `31-transactional-outbox-deep-dive.md`: DB commit과 메시지 발행을 안전하게 연결하는 방법
3. `29-consumer-transaction-guarantee.md`: Kafka consumer가 DB 처리와 offset commit을 다루는 방법
4. `25-redis-fair-exposure.md`: Redis로 빠른 노출 균등화를 만드는 방법
5. `27-click-aggregation-streams-vs-clickhouse.md`: 실시간 처리와 장기 분석 저장소를 나누는 방법
6. `33-overall-architecture-diagram.md`: 전체 컴포넌트가 어떻게 연결되는지 다시 확인
