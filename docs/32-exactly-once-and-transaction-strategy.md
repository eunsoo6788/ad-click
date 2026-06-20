# Producer/Consumer Exactly-Once와 Transaction 전략

Kafka에서 exactly-once와 transaction을 말할 때 가장 먼저 구분해야 할 것은 "Kafka 안에서 끝나는 처리"인지, "PostgreSQL 같은 외부 DB까지 포함하는 처리"인지다.

```text
Kafka -> Kafka
  Kafka transaction으로 exactly-once processing 가능

Kafka -> PostgreSQL
  Kafka transaction만으로는 부족
  DB transaction + idempotency + offset commit 순서가 필요

PostgreSQL -> Kafka
  Transactional Outbox + CDC 또는 polling relay가 필요
```

Apache Kafka 문서도 exactly-once 주장이 어디까지 적용되는지 세부 조건을 봐야 한다고 설명한다. Kafka는 producer idempotence, transactional producer, read-committed consumer를 제공하지만, 외부 destination system까지 exactly-once를 만들려면 그 시스템과의 협력이 필요하다.

## 용어 정리

### At-Most-Once

```text
0번 또는 1번 처리
유실 가능
중복 없음
```

예:

```text
offset commit
-> processing
-> processing 실패
-> 메시지는 다시 오지 않음
```

돈이 걸린 과금에는 부적합하다.

### At-Least-Once

```text
1번 이상 처리
유실 없음
중복 가능
```

예:

```text
processing
-> DB commit
-> offset commit 전 crash
-> 메시지 재수신
```

대부분의 비즈니스 consumer는 at-least-once를 기본으로 두고, DB 멱등성으로 중복 side effect를 막는다.

### Exactly-Once

```text
논리적으로 한 번만 처리된 것처럼 보이는 상태
```

Kafka 내부에서는 transaction과 read-committed consumer로 만들 수 있다. 외부 DB까지 포함하면 "물리적으로 한 번"보다 "중복이 와도 최종 결과가 한 번만 반영되는 구조"로 만든다.

## Producer 보장 단계

Producer 보장은 세 단계로 볼 수 있다.

```text
1. durable produce
2. idempotent produce
3. transactional produce
```

## 1단계: Durable Producer

메시지가 Kafka에 안전하게 기록되도록 한다.

권장 설정:

```properties
acks=all
retries=2147483647
delivery.timeout.ms=120000
request.timeout.ms=30000
```

broker/topic 권장 설정:

```properties
replication.factor=3
min.insync.replicas=2
unclean.leader.election.enable=false
```

`acks=all`은 leader가 in-sync replica 전체의 acknowledgement를 기다리게 한다. Kafka 문서에서도 `acks=all`이 가장 강한 durability guarantee라고 설명한다.

## 2단계: Idempotent Producer

producer retry 때문에 같은 메시지가 Kafka log에 중복 기록되는 것을 막는다.

권장 설정:

```properties
enable.idempotence=true
acks=all
retries=2147483647
max.in.flight.requests.per.connection=5
```

Kafka 3.0 이후 idempotence는 충돌 설정이 없으면 기본적으로 켜진다. 그래도 학습과 운영 명확성을 위해 명시하는 편이 좋다.

idempotent producer의 의미:

```text
broker 장애/네트워크 오류로 producer가 retry하더라도
같은 producer session의 retry 중복은 Kafka broker가 제거한다.
```

주의:

- application level에서 같은 business event를 새 record로 다시 만들면 Kafka producer idempotence로는 막을 수 없다.
- producer process가 재시작되고 같은 event를 새로 만들면 business key 기반 멱등성이 필요하다.
- idempotence는 단일 producer session에서 retry duplicate를 막는 기능으로 이해해야 한다.

### `enable.idempotence=true`와 `acks=all`이면 충분한가?

단순히 "producer가 Kafka topic에 이벤트를 안전하게 넣는다"는 목표라면 거의 핵심은 맞다.

```properties
enable.idempotence=true
acks=all
retries=2147483647
max.in.flight.requests.per.connection=5
```

하지만 이것이 해결하는 범위는 정확히 다음이다.

```text
producer가 같은 record를 retry할 때
Kafka broker가 producer id/sequence를 보고
같은 partition 안의 retry duplicate를 제거한다.
```

해결하지 못하는 것:

```text
애플리케이션이 같은 결제 이벤트를 새 outbox id로 두 번 생성
DB commit 후 Kafka publish 실패
Kafka publish 성공 후 DB rollback
producer 재시작 후 같은 business event 재발행
consumer가 같은 메시지를 두 번 처리
```

따라서 과금 시스템에서는 producer idempotence만 믿으면 안 된다.

```text
Kafka producer 안정성:
  enable.idempotence=true + acks=all

DB와 Kafka 사이 정합성:
  Transactional Outbox

consumer 중복 처리 방지:
  processed_kafka_messages + business unique key

Kafka topic 간 원자적 produce:
  transactional.id + Kafka transaction
```

## 3단계: Transactional Producer

여러 topic/partition에 쓰는 records를 하나의 Kafka transaction으로 묶는다.

권장 설정:

```properties
transactional.id=billing-worker-0
enable.idempotence=true
acks=all
```

`transactional.id`를 설정하면 idempotence가 자동으로 켜진다. `transactional.id`는 producer instance별로 stable하고 unique해야 한다.

기본 흐름:

```java
producer.initTransactions();

try {
    producer.beginTransaction();
    producer.send(new ProducerRecord<>("topic-a", key, value));
    producer.send(new ProducerRecord<>("topic-b", key, value));
    producer.commitTransaction();
} catch (KafkaException ex) {
    producer.abortTransaction();
}
```

보장:

```text
topic-a와 topic-b에 모두 보이거나
둘 다 aborted 처리되어 read_committed consumer에게 보이지 않는다.
```

주의:

- transaction 안에서 외부 PostgreSQL commit까지 원자적으로 묶이지 않는다.
- 같은 `transactional.id`를 가진 producer가 동시에 떠 있으면 fencing이 발생한다.
- transaction timeout을 넘기면 coordinator가 abort할 수 있다.
- transaction이 길어지면 consumer의 last stable offset 진행이 느려질 수 있다.

## Consumer 보장: Kafka -> Kafka

입력 topic을 읽고 출력 topic에 쓰는 처리라면 Kafka transaction으로 exactly-once processing을 만들 수 있다.

예:

```text
click-events
-> transform
-> click-aggregates
```

필수 consumer 설정:

```properties
enable.auto.commit=false
isolation.level=read_committed
```

필수 producer 설정:

```properties
transactional.id=stream-worker-0
enable.idempotence=true
acks=all
```

처리 흐름:

```mermaid
sequenceDiagram
    participant K1 as Input Topic
    participant C as Consumer
    participant P as Transactional Producer
    participant K2 as Output Topic
    participant O as Consumer Offsets

    K1->>C: poll records
    C->>P: beginTransaction
    P->>K2: produce output records
    P->>O: sendOffsetsToTransaction
    P->>P: commitTransaction
```

핵심은 output records와 consumed offsets를 같은 Kafka transaction에 넣는 것이다.

개념 코드:

```java
ConsumerRecords<String, String> records = consumer.poll(timeout);

producer.beginTransaction();
try {
    for (ConsumerRecord<String, String> record : records) {
        ProducerRecord<String, String> output = transform(record);
        producer.send(output);
    }

    Map<TopicPartition, OffsetAndMetadata> offsets = nextOffsets(records);
    producer.sendOffsetsToTransaction(offsets, consumer.groupMetadata());
    producer.commitTransaction();
} catch (Exception ex) {
    producer.abortTransaction();
    throw ex;
}
```

`sendOffsetsToTransaction`에 넣는 offset은 "마지막 처리한 offset"이 아니라 "다음에 읽을 offset"이다.

이 구조에서 crash가 나면:

- transaction commit 전 crash: output records와 offset commit 모두 abort 또는 미완료
- 재시작 후 같은 input 재처리
- 이미 commit된 transaction이면 output과 offset이 함께 반영

그래서 Kafka 내부 read-process-write pipeline에서는 exactly-once가 가능하다.

## Consumer 보장: Kafka -> PostgreSQL

과금 worker처럼 Kafka 메시지를 읽고 PostgreSQL에 돈을 차감하는 경우는 다르다.

Kafka transaction은 PostgreSQL transaction을 포함하지 않는다.

따라서 목표는 다음이다.

```text
Kafka는 at-least-once로 받는다.
PostgreSQL transaction과 unique constraint로 중복 side effect를 막는다.
offset은 DB commit 이후 commit한다.
```

권장 consumer 설정:

```properties
enable.auto.commit=false
isolation.level=read_committed
```

DB 테이블:

```sql
create table processed_kafka_messages (
    message_id varchar(160) primary key,
    topic varchar(160) not null,
    event_type varchar(120) not null,
    processed_at timestamp with time zone not null
);

create unique index uq_billing_click_debit
    on billing_ledger(click_id, type);
```

처리 흐름:

```mermaid
sequenceDiagram
    participant K as Kafka
    participant W as Billing Worker
    participant DB as PostgreSQL

    K->>W: CLICK_BILLING_REQUESTED
    W->>DB: begin transaction
    W->>DB: insert processed_kafka_messages(message_id)
    W->>DB: conditional budget debit
    W->>DB: insert billing_ledger
    W->>DB: insert result outbox event
    W->>DB: commit
    W->>K: commit offset
```

DB transaction 안에 넣을 것:

```text
1. processed_kafka_messages insert
2. click_id 멱등성 확인
3. balance 조건부 차감
4. billing_ledger insert
5. click status update
6. result outbox event insert
```

DB commit 이후:

```text
Kafka offset commit
```

이 방식은 Kafka 관점의 순수 exactly-once는 아니다. 하지만 비즈니스 결과는 exactly-once처럼 보인다.

```text
DB commit 후 offset commit 전 crash
-> Kafka 메시지 재수신
-> processed_kafka_messages unique 충돌
-> no-op
-> offset commit
```

이것을 보통 "effectively exactly once" 또는 "idempotent at-least-once processing"으로 본다.

## Consumer 보장: Kafka -> PostgreSQL -> Kafka

과금 worker가 DB에 원장을 쓰고 다시 `CLICK_BILLED` 이벤트를 Kafka로 내보내야 한다면, worker가 Kafka producer transaction으로 직접 output topic에 쓰고 싶을 수 있다.

하지만 이러면 세 시스템이 생긴다.

```text
input Kafka
PostgreSQL
output Kafka
```

Kafka transaction은 input offset과 output Kafka record는 묶을 수 있지만, PostgreSQL commit은 묶지 못한다.

따라서 과금 시스템의 권장 구조는:

```text
input Kafka consume
-> PostgreSQL transaction
   - processed marker
   - budget debit
   - ledger
   - result outbox event
-> DB commit
-> input Kafka offset commit
-> Debezium CDC가 result outbox를 output Kafka로 발행
```

```mermaid
flowchart LR
    A["click-billing-requested-events"] --> W["Billing Worker"]
    W --> DB["PostgreSQL transaction"]
    DB --> O["outbox_events"]
    O --> CDC["Debezium CDC"]
    CDC --> B["click-billed-events"]
```

이렇게 하면 DB 변경과 result event 생성 의도가 같은 PostgreSQL transaction에 들어간다.

## Producer 보장: PostgreSQL -> Kafka

DB 변경을 Kafka로 발행해야 하는 producer 역할은 애플리케이션 직접 publish보다 Transactional Outbox가 안전하다.

```text
DB transaction:
  business row 변경
  outbox row insert

after commit:
  Debezium CDC 또는 polling relay가 Kafka publish
```

이 프로젝트의 현재 기본 방향:

```text
Transactional Outbox + Debezium CDC
```

fallback:

```text
Polling Outbox Relay + KafkaOutboxEventSender
```

## 이 프로젝트 권장 전략

클릭 과금 서버에서는 다음처럼 나눈다.

### Ad Server

역할:

```text
클릭 수신
중복 click_id 방어
CLICK_BILLING_REQUESTED outbox 저장
```

보장 방식:

```text
PostgreSQL transaction
+ Transactional Outbox
+ Debezium CDC
```

Kafka producer를 애플리케이션이 직접 사용하지 않는다.

### Billing Worker

역할:

```text
CLICK_BILLING_REQUESTED consume
실제 예산 차감
원장 기록
결과 outbox 저장
```

보장 방식:

```text
Kafka at-least-once consume
+ PostgreSQL transaction
+ processed_kafka_messages
+ billing_ledger unique constraint
+ offset commit after DB commit
+ result outbox
```

### Analytics / ClickHouse 적재 Consumer

역할:

```text
CLICK_BILLED consume
ClickHouse 또는 read model 적재
```

보장 방식:

```text
message_id 멱등성
batch insert idempotency
offset commit after sink success
```

ClickHouse는 중복 제거 전략이 필요하다.

예:

```text
event_id를 dedupe key로 사용
ReplacingMergeTree
또는 별도 dedupe table
```

### Kafka Streams / Kafka-to-Kafka 집계

역할:

```text
실시간 window 집계
어뷰징 signal topic 생성
```

보장 방식:

```text
Kafka Streams exactly_once_v2
또는 직접 Kafka transaction 사용
```

외부 DB가 없고 Kafka topic 간 처리라면 Kafka EOS를 적극적으로 쓸 수 있다.

## 실패 케이스 비교

| 구조 | 실패 위치 | 안전장치 |
| --- | --- | --- |
| Kafka -> Kafka | output produce 후 offset commit 전 crash | `sendOffsetsToTransaction` |
| Kafka -> Kafka | transaction abort | `read_committed` consumer가 aborted record를 읽지 않음 |
| Kafka -> DB | DB commit 후 offset commit 전 crash | `processed_kafka_messages` unique |
| Kafka -> DB | offset commit 후 DB commit 실패 | 이 순서를 금지해야 함 |
| DB -> Kafka | DB commit 후 Kafka publish 실패 | outbox row가 남아 CDC/relay 재시도 |
| DB -> Kafka | Kafka 중복 발행 | consumer 멱등성 |

## 설정 체크리스트

Kafka 내부 EOS:

```properties
# consumer
enable.auto.commit=false
isolation.level=read_committed

# producer
transactional.id=<stable-unique-id>
enable.idempotence=true
acks=all
retries=2147483647
max.in.flight.requests.per.connection=5
```

Topic/broker durability:

```properties
replication.factor=3
min.insync.replicas=2
unclean.leader.election.enable=false
```

DB 포함 consumer:

```text
enable.auto.commit=false
DB transaction
processed message unique key
business unique key
conditional update
offset commit after DB commit
DLQ
reconciliation
```

Consumer 멱등성에서 Kafka 옵션의 역할은 제한적이다.

```properties
enable.auto.commit=false
isolation.level=read_committed
max.poll.records=100
```

- `enable.auto.commit=false`: DB commit 전에 offset이 자동으로 넘어가는 것을 막는다.
- `isolation.level=read_committed`: Kafka transaction에서 commit된 record만 읽는다.
- `max.poll.records`: 한 번에 처리할 batch 크기를 제한해 DB transaction과 retry 범위를 작게 유지한다.

실제 멱등성은 아래 DB 제약으로 만든다.

```text
processed_kafka_messages(message_id) primary key
billing_ledger(click_id, type) unique
ad_clicks(click_id) unique
```

## 피해야 할 패턴

### 1. Kafka offset 먼저 commit

```text
offset commit
-> DB transaction
-> DB failure
```

메시지는 다시 오지 않고 DB 반영도 없다. 유실이다.

### 2. DB commit 후 Kafka 직접 publish

```text
DB commit
-> Kafka publish
-> publish failure
```

DB에는 결과가 있는데 Kafka 이벤트가 없다. Outbox가 필요하다.

### 3. Kafka transaction으로 PostgreSQL까지 보호한다고 착각

Kafka transaction은 Kafka 내부 output records와 consumed offsets를 묶는다. PostgreSQL transaction은 별개다.

### 4. Producer idempotence만 믿고 business duplicate를 무시

같은 클릭 이벤트가 application level에서 두 번 생성되면 producer idempotence는 막지 못한다. `click_id`, `outboxEventId`, `request_id` 같은 business id가 필요하다.

## 결론

Kafka 내부에서 producer와 consumer exactly-once를 만들려면:

```text
idempotent producer
+ transactional.id
+ begin/commit/abort transaction
+ sendOffsetsToTransaction
+ read_committed consumer
+ enable.auto.commit=false
```

하지만 클릭 과금처럼 PostgreSQL 원장이 source of truth라면:

```text
Kafka transaction만으로는 부족하다.
```

이 프로젝트의 정답은 다음 조합이다.

```text
Producer side:
  Transactional Outbox + Debezium CDC

Consumer side:
  DB transaction + processed_kafka_messages + unique constraints
  offset commit after DB commit

Result event:
  Worker가 Kafka에 직접 publish하지 않고 result outbox 저장

Verification:
  reconciliation으로 원장/잔액/이벤트 차이 검증
```

이렇게 하면 Kafka가 메시지를 중복 전달하거나 worker가 중간에 죽어도 돈은 한 번만 차감되고, 이벤트는 유실되지 않고, 최종 상태는 정확히 한 번 처리된 것처럼 수렴한다.

## 참고 자료

- Apache Kafka 4.3 Documentation: Message Delivery Semantics  
  https://kafka.apache.org/43/design/design/#message-delivery-semantics
- Apache Kafka 4.3 Documentation: Using Transactions  
  https://kafka.apache.org/43/design/design/#using-transactions
- Apache Kafka 4.3 Producer Configs  
  https://kafka.apache.org/43/configuration/producer-configs/
- Apache Kafka 4.3 Consumer Configs  
  https://kafka.apache.org/43/configuration/consumer-configs/
- Apache Kafka 4.3 KafkaProducer Javadoc  
  https://kafka.apache.org/43/javadoc/org/apache/kafka/clients/producer/KafkaProducer.html
