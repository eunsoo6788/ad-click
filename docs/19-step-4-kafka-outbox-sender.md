# 4단계 구현 노트: Kafka Outbox Sender

4단계에서는 3단계에서 만든 polling outbox에 Kafka sender 구현체를 붙였다. 이제 outbox relay가 `PENDING` 또는 `FAILED` 이벤트를 읽고 Kafka topic으로 발행할 수 있다.

이후 기본 outbox 발행 경로는 CDC/Debezium으로 전환했다. 이 Kafka sender는 polling relay 기반 fallback과 단위 테스트용 구현으로 유지한다.

기본 설정에서는 Kafka 발행과 scheduler가 꺼져 있다. 따라서 로컬 테스트와 H2 기반 개발은 Kafka 없이 계속 동작한다. Kafka를 실험할 때만 설정을 켠다.

## 구현 범위

추가된 코드:

- `KafkaOutboxEventSender`
- `OutboxRelayScheduler`
- `OutboxRelaySchedulingConfiguration`
- `KafkaOutboxEventSenderTests`
- `compose.yaml`

변경된 설정:

- `spring-kafka` 의존성 추가
- Kafka bootstrap/producer 기본 설정 추가
- outbox Kafka sender와 relay scheduler feature flag 추가

## 현재 흐름

```mermaid
flowchart LR
    Billing["ClickBillingService"] --> DB["DB transaction"]
    DB --> Ledger["billing_ledger"]
    DB --> Outbox["outbox_events"]

    Relay["OutboxEventRelay"] --> Outbox
    Relay --> Sender["KafkaOutboxEventSender"]
    Sender --> Kafka["Kafka topic<br/>click-billed-events"]
```

중요한 점:

- 클릭 과금 트랜잭션은 Kafka에 직접 의존하지 않는다.
- Kafka가 죽어도 과금 성공 시 outbox row는 DB에 남는다.
- relay가 Kafka publish에 실패하면 event는 `FAILED`가 되고 다음 polling에서 재시도된다.

## 설정

기본값:

```properties
click-house.outbox.kafka.enabled=false
click-house.outbox.relay.enabled=false
```

Kafka 발행을 켜려면:

```properties
click-house.outbox.kafka.enabled=true
click-house.outbox.relay.enabled=true
```

주요 설정:

```properties
spring.kafka.bootstrap-servers=localhost:9092
spring.kafka.producer.key-serializer=org.apache.kafka.common.serialization.StringSerializer
spring.kafka.producer.value-serializer=org.apache.kafka.common.serialization.StringSerializer
spring.kafka.producer.acks=all
spring.kafka.producer.properties.enable.idempotence=true

click-house.outbox.kafka.topic.default=outbox-events
click-house.outbox.kafka.topic.click-billed=click-billed-events
click-house.outbox.relay.batch-size=100
click-house.outbox.relay.fixed-delay=5000
```

## Kafka message

`CLICK_BILLED` 이벤트는 `click-billed-events` topic으로 발행된다.

Kafka key:

```text
aggregateId
```

현재 `CLICK_BILLED`의 aggregate는 광고이므로 key는 `adId`다. 같은 광고의 이벤트를 같은 partition에 보내 순서를 어느 정도 보존하기 위한 선택이다.

Kafka value envelope:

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

`payload`는 outbox row의 `payload_json`을 JSON object로 다시 감싸 넣는다. consumer는 `outboxEventId` 또는 `payload.clickId` 기준으로 멱등 처리해야 한다.

## 로컬 Kafka

로컬 실험용 `compose.yaml`을 추가했다.

실행:

```bash
docker compose up -d kafka
```

애플리케이션 설정에서 Kafka sender와 relay를 켠 뒤 실행하면, outbox relay가 `click-billed-events` topic으로 이벤트를 발행한다.

## 테스트

추가한 테스트:

- `KafkaOutboxEventSender`가 `CLICK_BILLED` 이벤트를 `click-billed-events` topic으로 보낸다.
- Kafka message envelope에 outbox metadata와 payload가 들어간다.
- Kafka publish 실패가 exception으로 전파되고 relay가 이를 `FAILED`로 기록할 수 있다.

전체 테스트 결과:

```text
./gradlew test
BUILD SUCCESSFUL
```

## 현재 한계

- 아직 Kafka consumer는 없다.
- 아직 ClickHouse 적재는 없다.
- scheduler는 feature flag로 켤 수 있지만 운영형 locking은 아직 단순하다.
- 여러 relay 인스턴스 동시 실행 시 `for update skip locked` 기반 claim이 필요하다.
- topic 생성/스키마 관리는 아직 없다.

## 다음 단계

다음 학습 단계는 Kafka consumer와 분석 read model이다.

목표:

- `click-billed-events` consumer 구현
- consumer 멱등성 테이블 또는 read model unique key 설계
- 클릭 과금 집계 테이블 생성
- 같은 Kafka message를 여러 번 소비해도 집계가 중복되지 않게 만들기
- Kafka lag가 생겨도 과금 원장 정합성은 유지되는지 검증

이 단계가 끝나면 비동기 분석 경로가 생긴다. 그 다음에는 `ASYNC_SHADOW` billing으로 넘어갈 수 있다.
