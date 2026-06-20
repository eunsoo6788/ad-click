# Kafka Producer/Consumer 보장 전략

비동기 과금에서 목표는 "정확히 한 번처럼 보이는 처리"다. Kafka와 DB, 외부 consumer가 함께 움직이는 구조에서는 물리적인 exactly-once를 기대하기보다, 다음 조합으로 실질적인 정합성을 만든다.

```text
Producer: 유실 없이 적어도 한 번 발행
Consumer: 중복 메시지를 안전하게 무시
DB: 유니크 제약과 트랜잭션으로 최종 정합성 보장
```

## Producer 보장

현재 프로젝트의 기본 producer 보장은 CDC Outbox다.

Transactional Outbox 패턴 자체의 이유와 구현 방식 비교는 [Transactional Outbox Deep Dive](./31-transactional-outbox-deep-dive.md)를 기준 문서로 둔다.

Kafka 내부 exactly-once와 PostgreSQL까지 포함한 비즈니스 트랜잭션 보장의 차이는 [Producer/Consumer Exactly-Once와 Transaction 전략](./32-exactly-once-and-transaction-strategy.md)에 정리한다.

```mermaid
sequenceDiagram
    participant App
    participant DB
    participant Debezium
    participant Kafka

    App->>DB: begin transaction
    App->>DB: business data 변경
    App->>DB: outbox_events insert
    App->>DB: commit
    Debezium->>DB: committed WAL read
    Debezium->>Kafka: publish outbox message
```

보장하려는 것:

- DB commit이 성공했다면 outbox row도 있다.
- DB rollback이면 outbox row도 없다.
- Kafka publish는 Debezium이 commit된 outbox row만 보고 수행한다.

필수 설정/원칙:

- outbox row는 비즈니스 트랜잭션 안에서 저장한다.
- outbox event id는 전역 유니크해야 한다.
- Kafka key는 ordering이 필요한 단위로 잡는다. 현재는 `adId`.
- producer는 `acks=all`, idempotence enabled를 사용한다.
- topic replication factor와 `min.insync.replicas`를 운영 환경에 맞춘다.
- Debezium connector lag, error, task status를 모니터링한다.
- outbox row는 Kafka publish 확인 전 바로 삭제하지 않는다.

CDC 방식에서도 중복 발행은 가능하다고 봐야 한다. connector 재시작, offset commit 타이밍, Kafka retry 때문에 downstream은 항상 멱등해야 한다.

## Consumer 보장

consumer는 at-least-once를 전제로 만든다.

```mermaid
sequenceDiagram
    participant Kafka
    participant Consumer
    participant DB

    Kafka->>Consumer: message
    Consumer->>DB: begin transaction
    Consumer->>DB: insert processed_kafka_messages(message_id)
    alt first message
        Consumer->>DB: update read model or billing state
        Consumer->>DB: commit
    else duplicate
        Consumer->>DB: rollback or commit no-op
    end
    Consumer->>Kafka: commit offset after DB commit
```

필수 원칙:

- Kafka offset은 DB 처리가 끝난 뒤 commit한다.
- message id를 DB unique key로 기록한다.
- read model 업데이트와 processed marker insert를 같은 DB 트랜잭션에 넣는다.
- 같은 메시지를 다시 받아도 결과가 바뀌지 않아야 한다.
- 실패 메시지는 retry 후 DLQ로 보낼 수 있어야 한다.
- consumer lag와 처리 실패율을 모니터링한다.

현재 프로젝트에서는 `processed_kafka_messages`가 consumer 멱등성 테이블이다.

과금 consumer의 트랜잭션 경계와 offset commit 순서는 [Kafka Consumer 트랜잭션 보장 전략](./29-consumer-transaction-guarantee.md)에 더 자세히 정리한다.

## 비동기 과금 Consumer 보장

분석 consumer보다 실제 과금 consumer는 더 강하게 보호해야 한다.

`ASYNC_ACTIVE`로 갈 때 필요한 것:

- `click_id` unique
- `message_id` unique
- reservation debit과 ledger insert를 같은 DB 트랜잭션에 처리
- `CLICK_DEBIT` 원장은 click_id 기준 unique
- Kafka offset은 과금 트랜잭션 commit 이후 commit
- consumer crash 후 재처리되어도 중복 과금 없이 기존 결과 반환

즉 과금 consumer는 이렇게 동작해야 한다.

```text
1. message_id insert 시도
2. click_id 멱등성 확인
3. reservation 잔액 조건부 차감
4. billing_ledger insert
5. billing result 저장
6. DB commit
7. Kafka offset commit
```

## 실패 케이스별 기대 동작

| 실패 위치 | 기대 동작 |
| --- | --- |
| DB rollback | outbox event 없음 |
| Debezium publish 실패 | outbox row는 DB에 남고 재시도 |
| Kafka publish 중복 | consumer가 message id로 중복 무시 |
| consumer DB commit 전 crash | offset 미커밋, 재처리 |
| consumer DB commit 후 offset commit 전 crash | 재처리되지만 processed table 때문에 no-op |
| read model update 후 crash | 같은 트랜잭션에 processed marker가 있어야 재처리 안전 |

## 결론

Kafka 자체에 모든 정합성을 맡기지 않는다.

이 프로젝트의 기준:

```text
Producer side:
  Transactional Outbox + Debezium CDC

Consumer side:
  processed_kafka_messages + DB transaction + unique constraints

Billing side:
  click_id unique + ledger unique + reservation conditional update
```

이 조합이 있어야 비동기 과금에서도 "유실은 재시도하고, 중복은 무시하는" 구조가 된다.
