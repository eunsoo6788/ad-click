# Transactional Outbox Deep Dive

Transactional Outbox는 DB 트랜잭션과 메시지 발행 사이의 정합성 문제를 해결하기 위한 패턴이다.

이 프로젝트에서는 클릭 과금처럼 돈이 걸린 상태 변경을 PostgreSQL에 저장하고, 그 결과를 Kafka로 흘려보내야 한다. 이때 애플리케이션이 DB와 Kafka에 각각 따로 쓰면 dual-write 문제가 생긴다. Transactional Outbox는 이벤트를 먼저 DB 트랜잭션 안에 저장하고, 별도 relay 또는 CDC가 그 이벤트를 Kafka로 발행하게 만든다.

## 왜 필요한가

가장 단순한 코드는 다음처럼 보인다.

```text
1. DB에 과금 결과 저장
2. Kafka에 CLICK_BILLED 발행
```

하지만 이 코드는 두 시스템에 쓰는 작업이므로 하나의 원자적 트랜잭션이 아니다.

```mermaid
sequenceDiagram
    participant App
    participant DB
    participant Kafka

    App->>DB: update balance, insert ledger
    DB-->>App: commit success
    App->>Kafka: publish CLICK_BILLED
    Kafka--xApp: publish failed
```

결과:

```text
DB에는 과금됨
Kafka에는 이벤트 없음
분석/정산/알림/후속 worker는 과금 사실을 모름
```

반대 순서도 위험하다.

```mermaid
sequenceDiagram
    participant App
    participant Kafka
    participant DB

    App->>Kafka: publish CLICK_BILLED
    Kafka-->>App: publish success
    App->>DB: update balance, insert ledger
    DB--xApp: rollback
```

결과:

```text
Kafka에는 과금 이벤트가 있음
DB에는 실제 과금 없음
consumer는 존재하지 않는 과금을 처리할 수 있음
```

이런 문제가 dual-write 문제다.

## Outbox의 핵심 아이디어

비즈니스 변경과 이벤트 저장을 같은 DB 트랜잭션에 넣는다.

```mermaid
sequenceDiagram
    participant App
    participant DB
    participant Relay as Relay or CDC
    participant Kafka

    App->>DB: begin transaction
    App->>DB: update balance
    App->>DB: insert billing_ledger
    App->>DB: insert outbox_events
    App->>DB: commit

    Relay->>DB: read committed outbox event
    Relay->>Kafka: publish event
```

이제 DB commit이 성공하면 비즈니스 row와 outbox row가 함께 남는다. DB rollback이면 둘 다 사라진다.

```text
DB commit success
-> business data exists
-> outbox event exists
-> relay/CDC can retry Kafka publish

DB rollback
-> business data 없음
-> outbox event 없음
-> Kafka로 나갈 이벤트도 없음
```

중요한 점은 Outbox가 Kafka publish를 DB transaction 안에서 수행하는 것이 아니라는 점이다. Kafka publish는 나중에 일어나도 된다. 핵심은 "나중에 반드시 발행할 근거"를 DB commit 안에 남기는 것이다.

## Outbox가 보장하는 것과 보장하지 않는 것

보장하는 것:

- DB commit이 성공한 이벤트는 outbox table에 남는다.
- DB rollback된 이벤트는 outbox table에 남지 않는다.
- Kafka 장애가 있어도 과금 트랜잭션 자체는 성공할 수 있다.
- relay 또는 CDC가 복구되면 미발행 이벤트를 다시 발행할 수 있다.

보장하지 않는 것:

- Kafka consumer가 정확히 한 번만 받는 것
- 이벤트가 절대 중복 발행되지 않는 것
- downstream DB까지 하나의 전역 트랜잭션으로 묶이는 것
- 모든 aggregate 간의 전역 순서
- schema 변경을 자동으로 안전하게 처리하는 것

따라서 consumer는 항상 멱등해야 한다.

## 왜 2PC를 쓰지 않나

이론적으로는 DB와 Kafka를 2-phase commit으로 묶고 싶을 수 있다.

하지만 일반적인 서비스에서는 잘 쓰지 않는다.

이유:

- Kafka와 RDB를 하나의 XA transaction으로 묶는 운영 난이도가 높다.
- coordinator 장애가 전체 시스템 가용성에 영향을 준다.
- latency가 증가한다.
- 장애 복구가 복잡하다.
- cloud managed Kafka/RDB 환경에서 지원이 제한적일 수 있다.
- MSA에서는 각 서비스 DB와 메시지 브로커를 느슨하게 결합하는 편이 운영상 유리하다.

그래서 실무에서는 "전역 트랜잭션"보다 "local transaction + outbox + idempotent consumer" 조합을 많이 사용한다.

## 구현 방식 1: Polling Publisher

가장 이해하기 쉬운 방식이다.

```mermaid
flowchart LR
    App["Application Transaction"] --> DB["outbox_events"]
    Relay["Polling Publisher"] --> DB
    Relay --> Kafka["Kafka"]
```

애플리케이션은 비즈니스 트랜잭션 안에서 outbox row를 저장한다. 별도 publisher가 주기적으로 `PENDING` row를 읽어 Kafka로 발행하고 상태를 바꾼다.

### 기본 테이블

```sql
create table outbox_events (
    id varchar(36) primary key,
    aggregate_type varchar(80) not null,
    aggregate_id varchar(160) not null,
    event_type varchar(120) not null,
    topic varchar(160) not null,
    payload_json text not null,
    message_json text not null,
    status varchar(40) not null,
    attempt_count integer not null default 0,
    last_error varchar(1000),
    created_at timestamp with time zone not null,
    published_at timestamp with time zone
);
```

상태:

- `PENDING`: 아직 발행 전
- `PUBLISHED`: Kafka 발행 성공
- `FAILED`: 발행 실패, 재시도 가능

운영형으로 가면 다음 컬럼을 추가하는 것이 좋다.

```text
locked_by
locked_until
next_retry_at
max_attempts
dead_letter_reason
```

### Publisher 흐름

```text
1. PENDING/FAILED 이벤트 조회
2. row claim
3. Kafka publish
4. 성공 시 PUBLISHED
5. 실패 시 FAILED + attempt_count 증가
6. max retry 초과 시 DEAD_LETTER
```

여러 publisher 인스턴스가 동시에 돌면 같은 row를 중복으로 잡을 수 있다. PostgreSQL에서는 보통 `for update skip locked`를 쓴다.

```sql
select *
from outbox_events
where status in ('PENDING', 'FAILED')
  and (next_retry_at is null or next_retry_at <= now())
order by created_at, id
limit 100
for update skip locked;
```

### 장점

- 구현이 쉽다.
- Debezium/Kafka Connect 없이 시작할 수 있다.
- 로컬 테스트가 쉽다.
- 발행 상태를 DB에서 직접 볼 수 있다.
- 실패 재시도와 DLQ 정책을 애플리케이션 코드로 세밀하게 제어하기 쉽다.

### 단점

- DB polling 부하가 생긴다.
- 발행 지연이 polling interval에 영향을 받는다.
- publisher를 여러 대 띄우려면 row claim/lock 설계가 필요하다.
- outbox table이 커지면 index/partition/cleanup이 중요해진다.
- 애플리케이션이 Kafka producer 운영 책임을 가진다.

### 잘 맞는 경우

- 초기 MVP
- 이벤트량이 많지 않은 서비스
- CDC 운영 경험이 아직 없는 팀
- 발행 상태를 명시적으로 관리하고 싶은 경우
- 테스트 하네스에서 outbox 재처리를 검증하고 싶은 경우

## 구현 방식 2: CDC / Debezium

CDC 방식은 애플리케이션 publisher가 DB를 polling하지 않는다. Debezium이 PostgreSQL WAL을 읽고, committed outbox row를 Kafka로 발행한다.

```mermaid
flowchart LR
    App["Application Transaction"] --> DB["PostgreSQL outbox_events"]
    DB --> WAL["PostgreSQL WAL"]
    WAL --> Debezium["Debezium Connect"]
    Debezium --> Kafka["Kafka"]
```

이 프로젝트의 기본 방향은 CDC outbox다.

현재 connector는 `public.outbox_events`만 읽고, Debezium EventRouter가 `topic` 컬럼을 기준으로 Kafka topic을 결정한다.

```json
{
  "transforms.outbox.type": "io.debezium.transforms.outbox.EventRouter",
  "transforms.outbox.table.field.event.id": "id",
  "transforms.outbox.table.field.event.key": "aggregate_id",
  "transforms.outbox.table.field.event.type": "event_type",
  "transforms.outbox.table.field.event.payload": "message_json",
  "transforms.outbox.route.by.field": "topic",
  "transforms.outbox.route.topic.replacement": "${routedByValue}"
}
```

### 장점

- 애플리케이션이 Kafka publish를 직접 하지 않는다.
- polling query 부하가 없다.
- DB commit log 기준이라 commit된 row만 발행된다.
- 대용량 이벤트 발행에 적합하다.
- Kafka Connect ecosystem과 운영 도구를 활용할 수 있다.
- 여러 서비스의 outbox를 표준화하기 좋다.

### 단점

- Debezium, Kafka Connect, replication slot 운영 지식이 필요하다.
- PostgreSQL `wal_level=logical` 설정이 필요하다.
- connector 장애, task 실패, replication slot lag를 모니터링해야 한다.
- CDC lag가 커지면 이벤트 발행이 지연된다.
- outbox row cleanup을 너무 빨리 하면 connector가 읽기 전에 사라질 수 있다.
- 중복 발행 가능성은 여전히 있으므로 consumer 멱등성이 필요하다.

### 잘 맞는 경우

- 이벤트량이 많은 서비스
- 여러 팀/서비스가 같은 outbox 표준을 쓰는 조직
- Kafka Connect 운영 환경이 이미 있는 경우
- 애플리케이션 코드에서 publisher 운영 책임을 줄이고 싶은 경우
- DB commit log 기반으로 이벤트 발행을 표준화하고 싶은 경우

## 구현 방식 3: Transaction Synchronization / afterCommit Publish

Spring의 transaction synchronization 또는 domain event listener로 DB commit 이후 Kafka publish를 호출하는 방식도 있다.

```text
DB transaction commit
-> afterCommit callback
-> Kafka publish
```

이 방식은 outbox table을 두지 않는다.

### 장점

- 구현이 단순하다.
- 별도 outbox table이 필요 없다.
- 이벤트 발행 코드가 애플리케이션 안에 있어 흐름을 따라가기 쉽다.

### 단점

- commit 이후 Kafka publish가 실패하면 재시도 근거가 없다.
- 애플리케이션이 commit 직후 죽으면 이벤트가 유실된다.
- 운영자가 "어떤 이벤트가 발행되지 않았는지" 찾기 어렵다.
- 돈, 주문, 정산 같은 중요한 이벤트에는 부적합하다.

### 잘 맞는 경우

- 유실되어도 큰 문제가 없는 캐시 무효화 이벤트
- best-effort 알림
- 로컬 단일 애플리케이션 내부 이벤트

비동기 과금에는 권장하지 않는다.

## 구현 방식 4: Kafka Transaction

Kafka는 producer transaction과 exactly-once semantics를 지원한다. Kafka topic에서 읽고 다른 Kafka topic으로 쓰는 스트림 처리에는 강력하다.

```text
consume input topic
begin Kafka transaction
produce output topic
send consumed offsets to transaction
commit Kafka transaction
```

하지만 PostgreSQL 같은 외부 DB 트랜잭션은 Kafka transaction 안에 자동으로 포함되지 않는다.

비동기 과금 worker는 다음을 PostgreSQL에 저장해야 한다.

- processed message marker
- 예산 차감
- billing ledger
- click status
- result outbox event

이 작업은 DB 트랜잭션이 source of truth다. Kafka transaction만으로는 "DB에는 과금됐는데 Kafka output은 없음" 또는 반대 문제를 완전히 해결하지 못한다.

### 장점

- Kafka topic 간 처리에는 좋다.
- Kafka Streams/ksqlDB 같은 Kafka 내부 처리와 잘 맞는다.
- input offset과 output topic produce를 Kafka transaction으로 묶을 수 있다.

### 단점

- 외부 DB transaction을 포함하지 않는다.
- 과금 원장 같은 RDB source of truth와는 별도 멱등성 설계가 필요하다.
- 설정과 운영 난이도가 있다.

### 잘 맞는 경우

- Kafka topic -> Kafka topic 변환
- Kafka Streams 집계
- topic 간 exactly-once processing이 중요한 경우

비동기 과금처럼 DB 원장이 중심인 경우에는 `DB transaction + outbox + idempotent consumer`가 더 명확하다.

## 구현 방식 비교

| 방식 | 발행 주체 | 장점 | 단점 | 추천 용도 |
| --- | --- | --- | --- | --- |
| Polling Publisher | 애플리케이션 relay | 단순, 테스트 쉬움, 상태 관리 명확 | polling 부하, lock 설계 필요 | MVP, fallback |
| CDC / Debezium | Debezium Connect | 대용량 적합, 앱 책임 감소, WAL 기반 | 운영 난이도, CDC lag 관리 필요 | 운영형 outbox |
| afterCommit Publish | 애플리케이션 callback | 가장 단순 | 실패 시 재시도 근거 없음 | best-effort 이벤트 |
| Kafka Transaction | Kafka producer | Kafka 내부 EOS | 외부 DB와 원자성 없음 | Kafka-to-Kafka 처리 |

## 이 프로젝트의 현재 구현

현재 프로젝트는 두 방식을 모두 갖고 있다.

```text
기본 방향:
  CDC / Debezium Outbox

남겨둔 fallback:
  Polling Relay + KafkaOutboxEventSender
```

### Outbox 저장

`OutboxEventRepository.insertPending()`이 outbox row를 저장한다.

저장되는 주요 값:

- `id`: outbox event id
- `aggregate_type`: 예: `AD`
- `aggregate_id`: 예: `ad_id`
- `event_type`: 예: `CLICK_BILLING_REQUESTED`, `CLICK_BILLED`
- `topic`: Kafka topic
- `payload_json`: 비즈니스 payload 원본
- `message_json`: consumer가 읽는 envelope
- `status`: polling fallback용 상태

topic mapping:

```text
CLICK_BILLING_REQUESTED -> click-billing-requested-events
CLICK_BILLED            -> click-billed-events
default                 -> outbox-events
```

Kafka message envelope:

```json
{
  "outboxEventId": "outbox-id",
  "aggregateType": "AD",
  "aggregateId": "ad-id",
  "eventType": "CLICK_BILLING_REQUESTED",
  "createdAt": "2026-06-20T00:00:00Z",
  "payload": {
    "clickId": "click-id",
    "adId": "ad-id",
    "costPerClick": 100,
    "requestedAt": "2026-06-20T00:00:00Z"
  }
}
```

### 클릭 과금 트랜잭션과 Outbox

현재 동기 과금 단계에서는 새 클릭이 들어오면 `CLICK_BILLING_REQUESTED` 이벤트를 저장하고, 과금 성공 시 `CLICK_BILLED` 이벤트도 저장한다.

```mermaid
sequenceDiagram
    participant Service as ClickBillingService
    participant DB as PostgreSQL

    Service->>DB: begin transaction
    Service->>DB: insert ad_clicks PENDING
    Service->>DB: insert outbox CLICK_BILLING_REQUESTED
    Service->>DB: conditional debit
    alt billed
        Service->>DB: insert billing_ledger
        Service->>DB: insert outbox CLICK_BILLED
        Service->>DB: update click BILLED
    else rejected
        Service->>DB: update click REJECTED
    end
    Service->>DB: commit
```

향후 진짜 비동기 과금으로 전환하면 역할이 바뀐다.

```text
Ad Server:
  click 저장
  CLICK_BILLING_REQUESTED outbox 저장
  직접 과금하지 않음

Billing Worker:
  CLICK_BILLING_REQUESTED consume
  DB transaction으로 예산 차감/원장 기록
  CLICK_BILLED 또는 CLICK_BILLING_REJECTED outbox 저장
```

이때 worker도 결과 이벤트를 Kafka에 직접 publish하지 않고 outbox에 저장하는 편이 안전하다.

## Consumer 멱등성이 필요한 이유

Outbox는 "발행 근거"를 안전하게 남기는 패턴이다. 하지만 Kafka 발행이나 consumer 처리까지 exactly-once로 만들어주지는 않는다.

중복이 생기는 예:

- polling relay가 publish 성공 후 `PUBLISHED` 업데이트 전에 죽음
- Debezium connector가 재시작되며 일부 이벤트를 다시 발행
- Kafka producer retry로 중복 produce 가능
- consumer가 DB commit 후 offset commit 전에 죽음

따라서 consumer는 다음 기준으로 멱등해야 한다.

```text
message_id = outboxEventId
processed_kafka_messages.message_id unique
```

과금 worker는 여기에 더해 도메인 unique key도 필요하다.

```text
click_id unique
billing_ledger(click_id, type) unique
```

즉 같은 메시지가 두 번 와도 결과는 한 번만 반영되어야 한다.

## Ordering 설계

Kafka는 같은 partition 안에서만 순서를 보장한다. 따라서 key 설계가 중요하다.

현재 Debezium EventRouter는 `aggregate_id`를 Kafka key로 사용한다.

```text
event.key = aggregate_id
```

광고 단위 순서가 중요하면 `ad_id`를 key로 둔다.

장점:

- 같은 광고의 이벤트 순서가 같은 partition 안에서 유지된다.
- 광고별 과금/상태 변경 순서를 맞추기 쉽다.

단점:

- 특정 광고 트래픽이 매우 크면 hot partition이 될 수 있다.

대안:

```text
click_id key:
  클릭 단위 분산은 좋지만 광고 단위 순서는 약해진다.

ad_id + shard key:
  hot partition 완화 가능하지만 순서 모델이 복잡해진다.
```

과금 정합성은 Kafka ordering만 믿지 말고 DB 조건부 update와 unique constraint로 보호해야 한다.

## Cleanup과 보관

Outbox table은 계속 커진다. 운영에서는 cleanup 전략이 필요하다.

Polling 방식:

```text
PUBLISHED row는 일정 기간 후 삭제 또는 archive
FAILED/DEAD_LETTER row는 운영자가 확인할 때까지 보관
```

CDC 방식:

```text
Debezium이 읽기 전에 삭제하면 안 됨
connector lag를 보고 안전한 시점 이후 삭제
```

권장:

- `created_at` 기준 partition
- `PUBLISHED` + 충분히 오래된 row 삭제
- 삭제 전 CDC lag 확인
- 감사가 필요한 이벤트는 별도 archive table 또는 object storage에 보관

과금 관련 이벤트는 감사와 재처리 필요성이 있으므로 너무 빨리 삭제하면 안 된다.

## 운영 지표

Polling Publisher 지표:

- `outbox.pending.count`
- `outbox.failed.count`
- `outbox.publish.lag.seconds`
- `outbox.publish.success.rate`
- `outbox.publish.failure.rate`
- `outbox.max.attempt.count`
- relay batch 처리 시간

CDC/Debezium 지표:

- connector task status
- replication slot lag
- source-to-Kafka latency
- produced records per second
- connector error count
- Kafka Connect rebalance 횟수
- WAL disk usage

Consumer 지표:

- consumer lag
- duplicate message count
- processed message insert conflict count
- DLQ count
- processing latency
- DB transaction failure count

## 실패 케이스별 기대 동작

| 실패 위치 | 기대 동작 |
| --- | --- |
| DB transaction rollback | outbox row 없음, Kafka 이벤트 없음 |
| DB commit 성공 후 Kafka 장애 | outbox row 남음, 나중에 재발행 |
| polling relay publish 후 markPublished 전 crash | 이벤트 중복 가능, consumer 멱등 처리 |
| Debezium connector 중단 | outbox row/WAL 기준으로 재개 |
| Debezium 중복 발행 | consumer가 `outboxEventId`로 중복 무시 |
| consumer DB commit 후 offset commit 전 crash | 메시지 재수신, processed table로 no-op |
| poison message | retry 후 DLQ, 운영자 재처리 |

## 트러블슈팅

### 이벤트가 Kafka에 안 나간다

확인 순서:

1. outbox row가 생성되었는지 본다.
2. DB transaction이 commit되었는지 본다.
3. CDC 방식이면 Debezium connector task status를 본다.
4. replication slot lag와 WAL disk usage를 본다.
5. topic routing 컬럼과 connector 설정을 비교한다.
6. Kafka topic 존재 여부와 ACL을 확인한다.

### 같은 이벤트가 두 번 처리된다

정상 가능성으로 봐야 한다.

확인:

- consumer에 `processed_kafka_messages` insert가 있는가
- `message_id`가 `outboxEventId`로 고정되어 있는가
- 비즈니스 side effect와 processed marker가 같은 DB transaction인가
- offset commit이 DB commit 이후인가

### outbox table이 너무 커진다

확인:

- cleanup job이 있는가
- `status`, `created_at` index가 있는가
- partitioning이 필요한 규모인가
- Debezium lag 때문에 삭제를 멈춘 상태인가

### CDC lag가 커진다

확인:

- Kafka Connect task가 정상인지
- PostgreSQL WAL이 쌓이고 있는지
- outbox event payload가 너무 큰지
- Kafka broker produce latency가 높은지
- connector worker 리소스가 부족한지

## 학습용 구현 순서

1. DB 트랜잭션 안에서 outbox row를 저장한다.
2. polling publisher로 `PENDING` 이벤트를 Kafka에 발행한다.
3. consumer에서 `outboxEventId` 멱등 처리를 구현한다.
4. polling publisher에 retry, DLQ, `for update skip locked`를 추가한다.
5. Debezium CDC로 발행 경로를 전환한다.
6. polling publisher는 fallback과 테스트용으로 남긴다.
7. billing worker도 결과 이벤트를 outbox로 저장하도록 만든다.
8. cleanup, monitoring, reconciliation을 붙인다.

## 결론

Transactional Outbox는 "DB와 Kafka를 동시에 commit하는 기술"이 아니다.

정확한 표현은 다음과 같다.

```text
비즈니스 변경과 이벤트 생성 의도를 같은 DB transaction에 저장하고,
메시지 발행은 나중에 재시도 가능한 비동기 작업으로 분리하는 패턴
```

이 패턴을 사용하면 Kafka 장애가 과금 트랜잭션을 직접 깨지 않고, 애플리케이션 장애가 이벤트 유실로 이어질 가능성을 크게 줄일 수 있다.

하지만 중복 발행은 여전히 가능하다. 그래서 최종 정합성은 다음 조합으로 만든다.

```text
Transactional Outbox
+ CDC 또는 Polling Relay
+ Idempotent Consumer
+ DB unique constraints
+ Reconciliation
```

이 프로젝트에서는 운영형 목표로 CDC/Debezium Outbox를 사용하고, polling publisher는 학습과 fallback 용도로 유지한다.
