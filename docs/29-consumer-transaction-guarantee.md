# Kafka Consumer 트랜잭션 보장 전략

Kafka consumer의 트랜잭션 보장은 "Kafka 메시지 처리"와 "DB 변경"과 "offset commit"을 어떤 순서로 묶을 것인가의 문제다.

Kafka topic 간 exactly-once processing과 외부 DB를 포함한 비즈니스 트랜잭션 보장의 차이는 [Producer/Consumer Exactly-Once와 Transaction 전략](./32-exactly-once-and-transaction-strategy.md)에 정리한다.

특히 비동기 과금에서는 다음 사고를 막아야 한다.

- 메시지를 읽었는데 과금이 누락된다.
- 같은 메시지가 재처리되어 중복 과금된다.
- DB에는 과금됐는데 결과 이벤트가 발행되지 않는다.
- 결과 이벤트는 발행됐는데 DB 트랜잭션은 rollback된다.

## 핵심 결론

일반적인 외부 DB 연동 consumer에서는 Kafka와 DB를 하나의 물리 트랜잭션으로 묶으려 하지 않는다.

대신 다음 조합으로 "정확히 한 번처럼 보이는 처리"를 만든다.

```text
1. Kafka consumer는 at-least-once로 받는다.
2. DB 트랜잭션 안에서 멱등성 테이블과 비즈니스 변경을 함께 commit한다.
3. 결과 이벤트는 같은 DB 트랜잭션의 outbox에 저장한다.
4. DB commit 이후 Kafka offset을 commit한다.
5. 중복 재처리는 DB unique constraint로 no-op 처리한다.
```

## 권장 흐름

```mermaid
sequenceDiagram
    participant K as Kafka
    participant W as Billing Worker
    participant DB as PostgreSQL
    participant CDC as Debezium
    participant KO as Kafka Output Topic

    K->>W: CLICK_BILLING_REQUESTED
    W->>DB: begin transaction
    W->>DB: insert processed_kafka_messages(message_id)
    W->>DB: conditional budget debit
    W->>DB: insert billing_ledger
    W->>DB: update click status
    W->>DB: insert billing result outbox event
    W->>DB: commit
    W->>K: commit consumed offset
    CDC->>DB: read outbox WAL
    CDC->>KO: publish CLICK_BILLED / REJECTED
```

이 흐름에서 중요한 것은 결과 이벤트도 worker가 Kafka에 직접 발행하지 않고, DB outbox에 저장한다는 점이다. 그래야 "DB commit은 됐는데 결과 Kafka publish가 실패"하는 문제를 피할 수 있다.

## Consumer 처리 순서

비동기 과금 worker는 다음 순서로 처리한다.

```text
1. Kafka 메시지 수신
2. message_id, click_id, ad_id, amount 파싱
3. DB transaction 시작
4. processed_kafka_messages에 message_id insert
5. 이미 처리된 message_id면 no-op 후 commit
6. click_id 기준 중복 과금 여부 확인
7. budget balance 조건부 차감
8. billing_ledger insert
9. ad_clicks 상태 업데이트
10. 결과 outbox event insert
11. DB transaction commit
12. Kafka offset commit
```

## 필요한 DB 제약

Consumer 트랜잭션 보장의 핵심은 DB 제약이다.

```text
processed_kafka_messages.message_id unique
billing_ledger.click_id + ledger_type unique
ad_clicks.click_id unique
budget update는 balance >= amount 조건부 update
outbox_events.id unique
```

예산 차감은 다음처럼 조건부 update로 처리한다.

```sql
UPDATE ads
SET balance_amount = balance_amount - :amount,
    spent_amount = spent_amount + :amount
WHERE id = :ad_id
  AND balance_amount >= :amount
  AND status = 'ACTIVE';
```

영향받은 row가 1개면 과금 성공, 0개면 잔액 부족 또는 비활성 광고다.

## Offset commit 순서

Kafka offset은 반드시 DB commit 이후에 commit한다.

```text
좋은 순서:
DB commit -> Kafka offset commit

나쁜 순서:
Kafka offset commit -> DB commit
```

나쁜 순서에서는 offset은 이미 넘어갔는데 DB commit이 실패할 수 있다. 그러면 메시지는 다시 오지 않고 과금도 누락된다.

## 실패 케이스

| 실패 지점 | 결과 | 재처리 시 동작 |
| --- | --- | --- |
| DB transaction 시작 전 crash | offset 미커밋 | 메시지 재수신 후 정상 처리 |
| processed insert 후 DB commit 전 crash | DB rollback | 메시지 재수신 후 정상 처리 |
| budget debit 후 DB commit 전 crash | DB rollback | 메시지 재수신 후 정상 처리 |
| DB commit 후 offset commit 전 crash | DB 변경 완료, offset 미커밋 | 재수신되지만 message_id unique로 no-op |
| offset commit 후 crash | DB 변경 완료 | 메시지 재수신 없음 |
| 결과 outbox 저장 후 CDC 실패 | DB에 outbox 남음 | CDC 재시도 |
| CDC 중복 발행 | downstream 중복 가능 | downstream도 message_id로 멱등 처리 |

이 구조에서 가장 중요한 crash window는 `DB commit 후 offset commit 전 crash`다. 이 경우 Kafka는 메시지를 다시 보낼 수 있다. 그래서 consumer는 반드시 같은 메시지를 다시 받아도 중복 과금하지 않아야 한다.

## 결과 이벤트 발행은 어떻게 해야 하나?

과금 worker가 처리 결과를 다른 topic으로 발행해야 한다면 두 가지 방식이 있다.

### 권장: Worker도 Outbox 사용

```text
DB transaction 안에서:
- 예산 차감
- 원장 기록
- 결과 outbox event 저장

DB commit 후:
- CDC가 결과 이벤트 발행
```

장점:

- DB 변경과 결과 이벤트 생성이 원자적으로 묶인다.
- 결과 이벤트 발행 실패 시 outbox가 재시도 기준이 된다.
- producer와 consumer 모두 같은 정합성 패턴을 사용한다.

비동기 과금에서는 이 방식이 가장 안전하다.

### 대안: Kafka Transaction 사용

Kafka는 consumer offset commit과 output topic produce를 하나의 Kafka transaction으로 묶을 수 있다.

```text
consume input
begin Kafka transaction
process
produce output
send offsets to transaction
commit Kafka transaction
```

하지만 PostgreSQL 같은 외부 DB 트랜잭션은 여기에 자동으로 포함되지 않는다. 그래서 과금처럼 DB가 source of truth인 작업에서는 Kafka transaction만으로 충분하지 않다.

Kafka transaction은 "Kafka topic에서 읽고 Kafka topic으로 쓰는 스트림 처리"에는 좋지만, "DB에 돈을 차감하는 처리"에는 DB 멱등성과 outbox가 필요하다.

## Spring Kafka 구현 기준

Spring Kafka에서 과금 consumer는 다음 원칙으로 설정한다.

```text
enable.auto.commit=false
ack mode=manual 또는 manual_immediate
DB @Transactional 안에서 처리
DB commit 이후 acknowledgment.acknowledge()
예외 발생 시 acknowledge 하지 않음
retry 후 DLQ
```

## Consumer 멱등성 구현과 Kafka 옵션

Kafka consumer 멱등성은 Kafka 옵션 하나로 켜는 기능이 아니다. Kafka 옵션은 "offset을 언제 commit할지"와 "transactional message를 어떻게 읽을지"를 제어하고, 실제 중복 처리는 DB unique constraint로 막는다.

### 필수 Kafka Consumer 옵션

```properties
enable.auto.commit=false
isolation.level=read_committed
auto.offset.reset=earliest
max.poll.records=100
max.poll.interval.ms=300000
```

의미:

- `enable.auto.commit=false`: Kafka가 background에서 offset을 자동 commit하지 못하게 한다. DB commit 전에 offset이 넘어가면 메시지 유실이 생길 수 있다.
- `isolation.level=read_committed`: transactional producer가 abort한 record를 읽지 않는다. Kafka transaction을 쓰는 upstream이 있다면 거의 필수다.
- `auto.offset.reset=earliest`: consumer group의 offset이 없을 때 어디서부터 읽을지 결정한다. 운영에서는 의도에 따라 `earliest`, `latest`, `none`을 고른다.
- `max.poll.records`: 한 번에 처리할 record 수를 제한해서 DB transaction 시간과 retry 범위를 관리한다.
- `max.poll.interval.ms`: batch 처리 시간이 이 값을 넘으면 rebalance가 발생할 수 있으므로 처리 시간보다 충분히 크게 둔다.

Spring Kafka 설정 예시:

```properties
spring.kafka.consumer.enable-auto-commit=false
spring.kafka.consumer.properties.isolation.level=read_committed
spring.kafka.consumer.auto-offset-reset=earliest
spring.kafka.listener.ack-mode=manual
spring.kafka.listener.type=single
```

`ack-mode`는 운영 정책에 따라 `manual` 또는 `manual_immediate`를 쓴다. 중요한 것은 `acknowledge()`를 DB commit 이후에 호출하는 것이다.

### DB 멱등성 테이블

메시지 중복 처리를 막는 기준은 message id다.

```sql
create table processed_kafka_messages (
    message_id varchar(160) primary key,
    topic varchar(160) not null,
    event_type varchar(120) not null,
    processed_at timestamp with time zone not null
);
```

이 프로젝트에서는 `outboxEventId`를 `message_id`로 사용한다.

처리 흐름:

```text
1. message_id insert 시도
2. insert 성공이면 최초 처리
3. insert unique violation이면 이미 처리된 메시지
4. 이미 처리된 메시지는 비즈니스 로직 no-op
5. offset은 commit해도 됨
```

### 비즈니스 멱등성 key

`processed_kafka_messages`만으로는 부족할 수 있다. 같은 클릭이 다른 message id로 두 번 들어오는 경우도 막아야 한다.

과금 worker에서는 다음 unique key가 필요하다.

```sql
create unique index uq_ad_clicks_click_id
    on ad_clicks(click_id);

create unique index uq_billing_click_debit
    on billing_ledger(click_id, type);
```

즉 consumer 멱등성은 두 겹으로 만든다.

```text
message id 멱등성:
  같은 Kafka/outbox 메시지 재처리 방지

business id 멱등성:
  같은 클릭/결제 요청이 다른 메시지로 들어와도 중복 과금 방지
```

### Spring Kafka listener 예시

```java
@KafkaListener(topics = "click-billing-requested-events")
public void listen(String message, Acknowledgment ack) {
    billingWorkerService.process(message); // 내부 @Transactional
    ack.acknowledge();                     // DB commit 이후
}
```

`billingWorkerService.process()` 내부:

```java
@Transactional
public void process(BillingRequested event) {
    if (!processedMessageRepository.tryInsert(event.outboxEventId())) {
        return;
    }

    debitBudget(event);       // balance >= amount 조건부 update
    insertBillingLedger(event);
    insertResultOutbox(event);
}
```

중복 메시지면 `tryInsert()`가 false를 반환하고, 이후 로직은 실행하지 않는다. listener는 정상 처리로 보고 offset을 commit한다.

### 실패 시 동작

```text
DB commit 전 실패:
  ack 호출 안 함
  offset 미커밋
  Kafka가 재전달

DB commit 후 ack 전 crash:
  offset 미커밋
  Kafka가 재전달
  processed_kafka_messages 때문에 no-op
  offset commit

중복 메시지 수신:
  processed_kafka_messages insert 충돌
  no-op
  offset commit
```

### Retry와 DLQ 옵션

consumer 멱등성과 함께 retry/DLQ도 있어야 한다.

Spring Kafka 예시:

```properties
spring.kafka.listener.ack-mode=manual
spring.kafka.consumer.enable-auto-commit=false
spring.kafka.consumer.properties.isolation.level=read_committed
```

코드에서는 `DefaultErrorHandler`와 `DeadLetterPublishingRecoverer`를 사용해 다음 정책을 둔다.

```text
일시 오류:
  backoff 후 retry

복구 불가능 오류:
  DLQ publish 또는 DB failure table 기록
  성공적으로 격리한 뒤 offset commit
```

DLQ에 넣을 때도 `message_id`, `topic`, `partition`, `offset`, `error_class`, `error_message`를 남겨야 재처리할 수 있다.

개념 코드:

```java
@KafkaListener(topics = "click-billing-requested-events")
public void listen(BillingRequestedMessage message, Acknowledgment ack) {
    billingWorkerService.process(message); // 내부에서 DB @Transactional
    ack.acknowledge();                      // DB commit 이후 offset commit
}
```

`billingWorkerService.process()` 내부에서는 processed marker, budget debit, ledger insert, outbox insert를 같은 DB 트랜잭션으로 묶는다.

## Poison Message 처리

항상 성공하지 못하는 메시지가 있다.

예:

- payload schema가 깨짐
- 필수 field 누락
- 존재하지 않는 ad_id
- 복구 불가능한 도메인 오류

이 메시지를 무한 재시도하면 consumer partition이 막힌다.

권장 정책:

```text
1. 일시 오류는 retry
2. 정해진 횟수 초과 시 DLQ로 전송
3. DLQ 기록 또는 publish 성공 후 offset commit
4. 운영자가 DLQ를 분석하고 재처리 여부 결정
```

DLQ로 넘기는 것도 유실되면 안 되는 경우에는 DLQ 기록을 DB에 남기거나, DLQ publish 성공 후 offset을 commit해야 한다.

## 이 프로젝트의 기준

비동기 과금 active worker는 다음 구조를 목표로 한다.

```text
Input:
  click-billing-requested-events

DB transaction:
  processed_kafka_messages insert
  ad_clicks idempotency check/update
  ads conditional debit
  billing_ledger insert
  outbox_events insert CLICK_BILLED or CLICK_BILLING_REJECTED

After DB commit:
  Kafka offset commit

Output:
  Debezium CDC publishes billing result outbox event
```

이렇게 하면 Kafka가 메시지를 중복 전달해도 DB 제약이 중복 과금을 막고, worker가 죽어도 offset commit 순서 때문에 메시지가 누락되지 않는다.
