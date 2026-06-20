# 사용자 아키텍처 그림 리뷰

![img.png](img.png)

이 문서는 직접 그린 클릭 집계/비동기 과금 아키텍처 그림을 기준으로, 어떤 부분이 맞고 어떤 부분을 수정하면 더 정확한지 정리한다.

결론부터 말하면 큰 방향은 좋다. `Ad Server`, `Outbox/PostgreSQL`, `CDC`, `Worker`, `결제 DB`, `ClickHouse`, `Redis`를 분리해서 생각한 점이 핵심이다. 다만 몇 가지 화살표와 책임 경계를 고치면 더 정확한 빅테크 스타일 아키텍처가 된다.

## 원본 그림에서 좋은 점

- 클릭을 받는 `Ad Server`와 과금을 수행하는 `Worker Server`를 분리했다.
- `Outbox + PostgreSQL`을 두어 DB 트랜잭션과 이벤트 발행 정합성을 고민했다.
- `CDC`를 사용해 outbox 변경을 감지하려고 했다.
- 노출 균등화, 상품 순위, 단기 카운터, rate limit을 Redis로 빼려는 방향이 맞다.
- 로그 데이터 집계는 ClickHouse, 실시간 데이터 집계는 Kafka Streams로 나누려는 방향이 좋다.
- 결제용 PostgreSQL을 따로 그려 과금 원장을 분리하려는 의도가 좋다.

## 수정해야 할 핵심 포인트

### 1. CDC와 Worker 사이에는 Kafka가 있어야 한다

원본 그림은 `CDC -> Worker Server`처럼 보인다. 하지만 일반적인 CDC Outbox 구조에서 CDC는 Worker를 직접 호출하지 않는다.

정확한 흐름은 다음과 같다.

```mermaid
flowchart LR
    Ad["Ad Server"] -->|"TX: click + outbox insert"| Outbox["Outbox DB<br/>PostgreSQL"]
    Outbox -->|"WAL read"| CDC["CDC<br/>Debezium"]
    CDC -->|"publish"| Kafka["Kafka topic"]
    Kafka -->|"consume"| Worker["Billing Worker"]
    Worker -->|"TX: debit + ledger"| BillingDb["Billing DB<br/>PostgreSQL"]
```

CDC는 PostgreSQL WAL을 읽어 Kafka topic에 메시지를 발행한다. Worker는 Kafka consumer로 메시지를 가져간다.

이렇게 해야 하는 이유는 Worker가 잠시 죽거나 느려져도 Kafka가 버퍼 역할을 해주기 때문이다. CDC가 Worker를 직접 호출하면 Worker 장애가 곧 이벤트 전달 장애가 된다.

### 2. Transactional Outbox는 Redis가 아니라 DB 트랜잭션 쪽 개념이다

원본 그림에서 `transaction outbox pattern` 표시가 Ad Server에서 Redis로 내려가는 선 근처에 있어 헷갈릴 수 있다.

Outbox 패턴의 정확한 위치는 `Ad Server -> PostgreSQL` 쓰기 트랜잭션이다.

```text
Ad Server
  -> DB transaction begin
     -> ad_clicks insert
     -> outbox_events insert
  -> DB transaction commit
```

이 구조의 목적은 클릭 저장과 메시지 발행 요청을 하나의 DB commit으로 묶는 것이다. Redis read/write는 빠른 serving state를 다루는 경로라서 outbox 트랜잭션의 핵심 대상이 아니다.

### 3. Redis는 빠른 상태 저장소이지 과금 원장이 아니다

Redis에 다음 데이터를 두는 것은 좋다.

- 활성 광고 집합
- 광고별 최근 노출 카운터
- 광고별 단기 클릭 카운터
- rate limit 카운터
- 어뷰징 차단 목록
- 광고 중단 상태 캐시

하지만 Redis에 돈의 최종 상태를 두면 안 된다.

과금 기준은 PostgreSQL의 잔액과 `billing_ledger`다. Redis는 빠른 판단을 위한 캐시이므로 유실되거나 값이 조금 흔들려도 정산이 망가지지 않아야 한다.

### 4. Worker가 Redis에 쓰는 책임은 제한하는 것이 좋다

Worker가 Redis에 직접 쓰는 것이 항상 틀린 것은 아니다. 다만 Worker의 핵심 책임은 돈을 움직이는 것이다.

Worker의 핵심 책임:

- Kafka 메시지 멱등성 확인
- 클릭 멱등성 확인
- 광고 잔액 조건부 차감
- `billing_ledger` 기록
- 결제 성공/거절 결과 이벤트 저장

Worker가 Redis에 쓸 수 있는 데이터:

- 예산 소진 광고를 활성 광고 집합에서 제거
- 광고 상태를 `PAUSED_BUDGET_EXHAUSTED`로 캐싱
- serving plane에 빠르게 전달할 중단 신호

노출 균등화 카운터나 상품 순위 갱신은 보통 Ad Server 또는 Kafka Streams가 맡는 편이 자연스럽다.

## 반영된 최종 아키텍처 그림

아래 그림은 사용자가 다시 그린 구조를 문서용 Mermaid로 옮긴 것이다. 핵심은 `Ad Server -> Outbox + Click DB -> CDC -> Kafka -> Billing Worker` 흐름과, Redis가 과금 원장이 아니라 빠른 serving state라는 점이다.

```mermaid
flowchart LR
    User["Users"] --> AdServer["Ad Server"]

    AdServer -->|"impression/click accepted"| OutboxPg["Outbox + Click DB<br/>PostgreSQL"]
    OutboxPg -->|"WAL"| CDC["CDC<br/>Debezium"]
    CDC -->|"publish"| Kafka["Kafka"]

    Kafka -->|"raw logs"| ClickHouse["ClickHouse"]
    Kafka -->|"stream aggregation"| Streams["Kafka Streams"]
    Kafka -->|"billing requested"| Worker["Billing Worker"]

    AdServer -->|"read active ads<br/>fairness counters<br/>rate limit"| Redis["Redis"]
    Streams -->|"fairness feedback<br/>abuse score"| Redis
    Worker -->|"pause ad when budget exhausted"| Redis

    Worker -->|"debit + ledger"| BillingPg["Billing PostgreSQL"]
    Worker -->|"billing result outbox"| BillingPg
```

그림을 읽는 순서는 다음과 같다.

1. 사용자가 광고를 보거나 클릭하면 `Ad Server`가 요청을 받는다.
2. `Ad Server`는 Redis에서 활성 광고, 노출 균등화 카운터, rate limit 상태를 읽는다.
3. 유효한 노출/클릭 후보는 `Outbox + Click DB`에 저장된다.
4. CDC가 PostgreSQL WAL을 읽어 Kafka에 이벤트를 발행한다.
5. Kafka 이벤트는 세 갈래로 흐른다. 원본 로그는 ClickHouse, 실시간 집계는 Kafka Streams, 과금 요청은 Billing Worker로 간다.
6. Billing Worker는 결제 DB에 잔액 차감과 원장을 기록하고, 예산 소진 시 Redis에 광고 중단 신호를 반영한다.
7. Kafka Streams는 집계와 어뷰징 신호를 만들어 Redis에 serving 피드백을 준다.

## 클릭 요청 상세 흐름

```mermaid
sequenceDiagram
    participant User as 사용자
    participant AdServer as Ad Server
    participant Redis as Redis
    participant OutboxPg as Outbox PostgreSQL
    participant CDC as Debezium CDC
    participant Kafka as Kafka
    participant Worker as Billing Worker
    participant BillingPg as Billing PostgreSQL

    User->>AdServer: 광고 클릭
    AdServer->>Redis: rate limit, abuse cache 확인
    Redis-->>AdServer: 통과 또는 차단

    alt 정상 클릭 후보
        AdServer->>OutboxPg: TX A begin
        AdServer->>OutboxPg: ad_clicks insert
        AdServer->>OutboxPg: outbox_events insert CLICK_BILLING_REQUESTED
        AdServer->>OutboxPg: TX A commit
        AdServer-->>User: landing page redirect

        OutboxPg-->>CDC: committed WAL
        CDC->>Kafka: CLICK_BILLING_REQUESTED publish
        Kafka->>Worker: consume

        Worker->>BillingPg: TX B begin
        Worker->>BillingPg: processed_kafka_messages insert
        Worker->>BillingPg: balance conditional debit
        Worker->>BillingPg: billing_ledger insert
        Worker->>BillingPg: billing result outbox insert
        Worker->>BillingPg: TX B commit
        Worker-->>Kafka: offset commit
    else 어뷰징 또는 rate limit 차단
        AdServer-->>User: reject or no-charge redirect
    end
```

## 노출 요청 상세 흐름

```mermaid
flowchart TD
    A["블로그 광고 슬롯 요청"] --> B["Ad Server"]
    B --> C["Redis에서 활성 광고 후보 조회"]
    C --> D["Redis에서 최근 노출 카운터 조회"]
    D --> E["목표 대비 덜 노출된 광고 선택"]
    E --> F["Redis 노출 카운터 증가"]
    F --> G["광고 creative 반환"]
    G --> H["노출 이벤트를 Kafka로 비동기 기록"]
    H --> I["ClickHouse 장기 분석"]
    H --> J["Kafka Streams 실시간 피드백"]
    J --> K["Redis 노출 균등화 상태 보정"]
```

## 컴포넌트별 책임 정리

| 컴포넌트 | 해야 하는 일 | 하지 않는 것이 좋은 일 |
| --- | --- | --- |
| Ad Server | 광고 노출 선택, 클릭 접수, click row와 outbox row 저장 | Kafka에 직접 과금 메시지 발행 |
| Outbox PostgreSQL | 클릭 원본과 outbox event를 같은 트랜잭션으로 보관 | 대량 분석 쿼리 담당 |
| CDC | committed outbox row를 Kafka로 발행 | 비즈니스 로직 수행 |
| Kafka | Worker와 분석 시스템 사이의 이벤트 버퍼 | 돈의 최종 원장 역할 |
| Billing Worker | 과금 트랜잭션, 원장 기록, 멱등성 처리 | 노출 광고 선택 |
| Billing PostgreSQL | 잔액, 원장, 처리 메시지 기록 | Redis처럼 초고속 카운터 처리 |
| Redis | 노출 균등화, rate limit, 활성 광고 캐시 | 최종 결제 원장 |
| Kafka Streams | 실시간 집계, 어뷰징 신호, Redis 피드백 | 장기 원본 로그 저장 |
| ClickHouse | 대량 로그 분석, 리포트, 장기 집계 | 결제 성공 여부의 최종 판단 |

## 최종 요약

원본 그림은 방향이 맞다. 고쳐야 할 핵심은 세 가지다.

1. `CDC -> Worker`가 아니라 `CDC -> Kafka -> Worker`다.
2. Outbox 패턴은 `Ad Server -> PostgreSQL` 트랜잭션에 붙는다.
3. Redis는 빠른 serving state이고, 과금 원장은 PostgreSQL이 담당한다.

이렇게 고치면 대용량 트래픽에서 각 컴포넌트가 독립적으로 확장된다. Ad Server는 빠르게 요청을 받고, Kafka는 버퍼가 되고, Worker는 돈을 안전하게 움직이고, ClickHouse는 큰 로그를 분석한다.
