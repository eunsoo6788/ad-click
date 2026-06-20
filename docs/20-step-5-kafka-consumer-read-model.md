# 분석 Read Model 구현 노트: Kafka Consumer

이번 단계에서는 `click-billed-events` Kafka 메시지를 소비해서 분석용 read model에 반영하는 consumer 경로를 구현했다. 핵심은 Kafka consumer가 같은 메시지를 여러 번 받을 수 있다는 전제를 코드에 반영하는 것이다.

## 구현 범위

추가된 코드:

- `ClickBilledKafkaListener`
- `ClickBilledEventProjectionService`
- `ClickBilledEventProjectionResult`
- `AdBillingSummaryRepository`
- `AdBillingSummary`
- `ClickBilledEventProjectionServiceTests`

추가된 테이블:

- `processed_kafka_messages`
- `ad_billing_summary`

## 전체 흐름

```mermaid
flowchart LR
    Kafka["Kafka topic<br/>click-billed-events"] --> Listener["ClickBilledKafkaListener"]
    Listener --> Projection["ClickBilledEventProjectionService"]
    Projection --> Dedupe["processed_kafka_messages"]
    Projection --> Summary["ad_billing_summary"]
```

Listener는 기본 설정에서 꺼져 있다.

```properties
click-house.analytics.kafka.enabled=false
```

실제 Kafka consumer를 켜려면:

```properties
click-house.analytics.kafka.enabled=true
```

## 메시지 멱등성

Kafka consumer는 at-least-once 처리를 전제로 한다. 같은 메시지가 중복으로 들어올 수 있으므로, `outboxEventId`를 `processed_kafka_messages.message_id`에 먼저 기록한다.

처리 순서:

1. message JSON 파싱
2. `outboxEventId` 추출
3. `processed_kafka_messages` insert 시도
4. 이미 있으면 중복 메시지로 보고 종료
5. 처음 처리하는 메시지면 `ad_billing_summary` 업데이트

```mermaid
flowchart TD
    A["Consume message"] --> B["Insert outboxEventId into processed_kafka_messages"]
    B -->|duplicate key| C["Already processed<br/>skip summary update"]
    B -->|insert ok| D["Update ad_billing_summary"]
    D --> E["Commit transaction"]
```

이렇게 하면 consumer가 같은 Kafka message를 다시 받아도 집계가 중복 증가하지 않는다.

## Read Model

`ad_billing_summary`는 분석/조회용 테이블이다.

```sql
create table if not exists ad_billing_summary (
    ad_id varchar(36) primary key,
    billed_click_count bigint not null default 0,
    billed_amount bigint not null default 0,
    last_click_id varchar(160),
    last_billed_at timestamp with time zone,
    updated_at timestamp with time zone not null
);
```

현재 집계:

- 광고별 과금 클릭 수
- 광고별 과금액 합계
- 마지막 클릭 ID
- 마지막 과금 시각

이 테이블은 정산 기준 원장이 아니다. 광고주 리포트나 운영 조회를 빠르게 만들기 위한 read model이다. 정산 기준은 계속 `billing_ledger`다.

## Kafka Message Envelope

consumer는 4단계 sender가 만든 envelope를 읽는다.

```json
{
  "outboxEventId": "outbox-id",
  "aggregateType": "AD",
  "aggregateId": "ad-id",
  "eventType": "CLICK_BILLED",
  "createdAt": "2026-06-13T00:00:00Z",
  "payload": {
    "clickId": "click-id",
    "adId": "ad-id",
    "amount": 100,
    "balanceAfter": 900,
    "billedAt": "2026-06-13T00:00:00Z"
  }
}
```

지원하는 event type은 현재 `CLICK_BILLED`뿐이다. 다른 event type이 들어오면 예외를 던진다.

## 테스트한 시나리오

- `CLICK_BILLED` 이벤트 1건을 projection하면 summary가 생성된다.
- 같은 `outboxEventId` 메시지를 두 번 projection해도 집계는 한 번만 증가한다.
- 같은 광고에 서로 다른 메시지 2건이 들어오면 클릭 수와 금액이 누적된다.
- 지원하지 않는 event type은 처리하지 않고 예외를 던진다.

실행 결과:

```text
./gradlew test
BUILD SUCCESSFUL
```

## 왜 이 단계가 중요한가

비동기 과금으로 가면 Kafka message 중복, consumer crash, offset commit 실패가 자연스럽게 발생한다. 분석 read model에서 먼저 멱등 consumer를 익히면, 이후 `ASYNC_SHADOW`와 `ASYNC_ACTIVE` 과금 consumer를 만들 때 같은 원칙을 적용할 수 있다.

## 현재 한계

- 실제 Kafka broker를 띄운 end-to-end 테스트는 아직 없다.
- ClickHouse 적재는 아직 없다.
- consumer DLQ, retry topic, backoff 정책은 없다.
- schema registry나 이벤트 버전 관리는 아직 없다.

## 다음 단계

다음 단계는 `ASYNC_SHADOW` billing이다.

목표:

- 클릭 요청 이벤트를 Kafka로 흘린다.
- shadow consumer가 실제 돈을 차감하지 않고 "비동기 과금이었다면 어떤 결과였는지" 계산한다.
- 동기 과금 결과와 shadow 결과를 비교한다.
- Kafka 재처리와 중복 이벤트에도 shadow 결과가 중복되지 않게 만든다.

이 단계가 끝나야 실제 `Budget Reservation`으로 넘어갈 준비가 된다.
