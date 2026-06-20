# 3단계 구현 노트: Polling Outbox

3단계에서는 클릭 과금 트랜잭션 안에서 outbox event를 함께 저장하고, 별도 polling relay가 `PENDING` 이벤트를 sender로 전달하는 구조를 구현했다.

이후 단계에서 기본 발행 경로는 CDC/Debezium 방식으로 전환했다. polling relay는 로컬 학습, 테스트, fallback 실험용으로 남겨둔다.

Kafka는 아직 붙이지 않았다. 이번 단계의 목표는 Kafka를 안전하게 붙일 수 있는 발판을 만드는 것이다.

## 구현 범위

추가된 코드:

- `OutboxEvent`
- `OutboxEventStatus`
- `OutboxEventRepository`
- `OutboxEventRelay`
- `OutboxEventSender`
- `OutboxRelayResult`
- `JacksonConfiguration`
- `OutboxEventRelayTests`

변경된 코드:

- `ClickBillingService`: 과금 성공 시 `CLICK_BILLED` outbox event 저장
- `schema.sql`: `outbox_events` 테이블 추가
- `build.gradle.kts`: Jackson databind 의존성 추가

## 왜 Outbox를 넣었나

DB와 Kafka에 동시에 쓰는 단순 코드는 dual-write 문제가 있다.

Outbox를 사용하는 이유, 구현 방식별 장단점, CDC와 polling의 차이는 [Transactional Outbox Deep Dive](./31-transactional-outbox-deep-dive.md)에 자세히 정리한다.

```text
DB commit 성공, Kafka publish 실패
=> 돈은 차감됐는데 이벤트가 없음

Kafka publish 성공, DB rollback
=> 돈은 차감되지 않았는데 이벤트가 있음
```

Outbox는 이 문제를 줄이기 위해 이벤트를 먼저 DB 트랜잭션 안에 저장한다.

```mermaid
sequenceDiagram
    participant Billing as ClickBillingService
    participant DB
    participant Relay as OutboxEventRelay
    participant Sender as OutboxEventSender

    Billing->>DB: begin transaction
    Billing->>DB: insert ad_clicks
    Billing->>DB: update ads balance
    Billing->>DB: insert billing_ledger
    Billing->>DB: insert outbox_events
    Billing->>DB: commit

    Relay->>DB: find PENDING/FAILED events
    Relay->>Sender: send(event)
    Sender-->>Relay: success
    Relay->>DB: mark PUBLISHED
```

이제 과금이 성공했다면 `billing_ledger`와 `outbox_events`가 같은 DB commit 안에 남는다.

## Outbox 테이블

현재 스키마:

```sql
create table if not exists outbox_events (
    id varchar(36) primary key,
    aggregate_type varchar(80) not null,
    aggregate_id varchar(160) not null,
    event_type varchar(120) not null,
    payload_json clob not null,
    status varchar(40) not null,
    attempt_count integer not null default 0,
    last_error varchar(1000),
    created_at timestamp with time zone not null,
    published_at timestamp with time zone
);
```

상태:

- `PENDING`: 아직 발행되지 않음
- `PUBLISHED`: sender 전달 성공
- `FAILED`: sender 전달 실패, 다음 polling에서 재시도 가능

## CLICK_BILLED 이벤트

과금 성공 시 아래 payload를 outbox에 저장한다.

```json
{
  "clickId": "click-123",
  "adId": "ad-123",
  "amount": 100,
  "balanceAfter": 900,
  "billedAt": "2026-06-13T00:00:00Z"
}
```

저장 조건:

- `BILLED` 클릭만 `CLICK_BILLED` 이벤트를 만든다.
- 중복 클릭은 이벤트를 만들지 않는다.
- 예산 부족 클릭은 이벤트를 만들지 않는다.

## Polling Relay

`OutboxEventRelay.publishReadyEvents(limit)`는 다음 순서로 동작한다.

1. `PENDING`, `FAILED` 이벤트를 오래된 순서로 조회한다.
2. `OutboxEventSender.send(event)`를 호출한다.
3. 성공하면 `PUBLISHED`로 변경한다.
4. 실패하면 `FAILED`로 변경하고 `attempt_count`를 증가시킨다.

```mermaid
flowchart TD
    A["publishReadyEvents"] --> B["find PENDING/FAILED"]
    B --> C["send event"]
    C -->|success| D["mark PUBLISHED"]
    C -->|failure| E["mark FAILED<br/>attempt_count + 1"]
```

현재 `OutboxEventSender`는 인터페이스만 있다. 테스트에서는 fake sender를 사용했고, 다음 단계에서 Kafka sender를 붙인다.

## 테스트한 시나리오

과금 서비스:

- 과금 성공 시 `CLICK_BILLED` outbox event가 1건 생성된다.
- 같은 클릭을 반복해도 outbox event가 중복 생성되지 않는다.
- 동시 클릭에서 실제 과금된 건수만큼 outbox event가 생성된다.

relay:

- `PENDING` 이벤트를 sender로 전달하고 `PUBLISHED`로 변경한다.
- sender 실패 시 `FAILED`로 변경하고 `attempt_count`를 증가시킨다.
- `FAILED` 이벤트는 다음 polling에서 재시도되어 `PUBLISHED`가 될 수 있다.

실행 결과:

```text
./gradlew test
BUILD SUCCESSFUL
```

## 현재 한계

현재 구현은 학습용 polling outbox다.

한계:

- 아직 Kafka producer가 없다.
- 아직 scheduler가 없다.
- 여러 relay 인스턴스가 동시에 돌 때 row claim을 강하게 보호하지 않는다.
- PostgreSQL의 `for update skip locked`를 아직 사용하지 않는다.
- poison message와 max retry 정책이 없다.

운영형 PostgreSQL polling은 보통 아래 패턴을 쓴다.

```sql
select *
from outbox_events
where status in ('PENDING', 'FAILED')
order by created_at
limit 100
for update skip locked;
```

이 프로젝트에서는 다음 단계에서 Kafka sender를 붙인 뒤, 그 다음에 claim/lock/retry 정책을 강화한다.

## 다음 단계

4단계는 Kafka 분석 파이프라인이다.

할 일:

- Kafka 의존성 추가
- `OutboxEventSender`의 Kafka 구현체 추가
- `CLICK_BILLED` 이벤트 topic 설계
- consumer 멱등성 전략 문서화
- Kafka가 죽어도 과금 트랜잭션은 성공하고 outbox에 남는지 테스트

Outbox가 준비되었기 때문에 이제 Kafka는 과금 트랜잭션 바깥에서 안전하게 연결할 수 있다.
