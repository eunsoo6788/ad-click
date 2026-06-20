# 5단계 구현 노트: CDC Outbox와 Async Shadow Billing

이번 단계에서는 두 가지를 구현했다.

- Outbox 발행 경로를 polling 중심에서 CDC/Debezium 중심으로 전환
- `CLICK_BILLING_REQUESTED` 이벤트를 기반으로 `ASYNC_SHADOW` billing 구현

목표는 실제 돈을 움직이는 `ASYNC_ACTIVE`로 바로 넘어가지 않고, 비동기 과금이었다면 어떤 결과가 나왔을지 shadow read model에서 계산한 뒤 현재 동기 과금 결과와 비교하는 것이다.

## CDC Outbox 전환

CDC/Debezium 방식이 polling publisher와 어떻게 다르고, 어떤 운영 지표를 봐야 하는지는 [Transactional Outbox Deep Dive](./31-transactional-outbox-deep-dive.md)에 정리한다.

기존 polling 방식:

```mermaid
flowchart LR
    App["App transaction"] --> DB["outbox_events"]
    Relay["Polling relay"] --> DB
    Relay --> Kafka["Kafka"]
```

변경한 CDC 방식:

```mermaid
flowchart LR
    App["App transaction"] --> DB["PostgreSQL outbox_events"]
    DB --> WAL["PostgreSQL WAL"]
    WAL --> Debezium["Debezium Connect"]
    Debezium --> Kafka["Kafka topics"]
```

애플리케이션은 여전히 같은 DB 트랜잭션 안에서 outbox row를 저장한다. 다만 Kafka 발행은 앱 poller가 아니라 Debezium이 PostgreSQL WAL을 읽어서 처리한다.

## Outbox Row 구조 변경

`outbox_events`에 CDC 라우팅용 컬럼을 추가했다.

```sql
topic varchar(160) not null,
payload_json text not null,
message_json text not null
```

역할:

- `topic`: Debezium EventRouter가 Kafka topic을 결정할 때 사용
- `payload_json`: 비즈니스 payload 원본
- `message_json`: Kafka consumer가 바로 읽을 envelope

`message_json` 예시:

```json
{
  "outboxEventId": "outbox-id",
  "aggregateType": "AD",
  "aggregateId": "ad-id",
  "eventType": "CLICK_BILLING_REQUESTED",
  "createdAt": "2026-06-13T00:00:00Z",
  "payload": {
    "clickId": "click-id",
    "adId": "ad-id",
    "costPerClick": 100,
    "requestedAt": "2026-06-13T00:00:00Z"
  }
}
```

CDC 방식에서는 Debezium이 이 `message_json`을 Kafka value로 발행한다.

## Debezium 설정

추가 파일:

- `compose.yaml`
- `infra/debezium/outbox-connector.json`
- `application-cdc.properties`

로컬 CDC 실험 흐름:

```bash
docker compose up -d postgres kafka connect
curl -X POST http://localhost:8083/connectors \
  -H "Content-Type: application/json" \
  --data @infra/debezium/outbox-connector.json
./gradlew bootRun --args='--spring.profiles.active=cdc'
```

`application-cdc.properties`에서는 polling relay와 앱 Kafka sender를 끄고, Kafka consumer만 켠다.

```properties
click-house.outbox.kafka.enabled=false
click-house.outbox.relay.enabled=false
click-house.analytics.kafka.enabled=true
click-house.shadow.kafka.enabled=true
```

즉 outbox 발행은 Debezium이 맡고, 애플리케이션은 Kafka consumer만 실행한다.

## 새 이벤트: CLICK_BILLING_REQUESTED

`ClickBillingService`가 새 클릭을 받으면 과금 여부와 관계없이 `CLICK_BILLING_REQUESTED` outbox event를 저장한다.

이벤트 생성 조건:

- 새 `click_id`인 경우 생성
- 중복 클릭이면 생성하지 않음
- 예산 부족 클릭도 생성함

과금 성공 시에는 기존처럼 `CLICK_BILLED`도 추가로 생성한다.

```mermaid
sequenceDiagram
    participant Service as ClickBillingService
    participant DB

    Service->>DB: insert ad_clicks PENDING
    Service->>DB: insert outbox CLICK_BILLING_REQUESTED
    Service->>DB: conditional debit
    alt billed
        Service->>DB: insert billing_ledger
        Service->>DB: insert outbox CLICK_BILLED
        Service->>DB: mark click BILLED
    else budget exhausted
        Service->>DB: mark click REJECTED_BUDGET_EXHAUSTED
    end
```

## Async Shadow Billing

추가된 코드:

- `AsyncShadowBillingService`
- `AsyncShadowBillingKafkaListener`
- `AsyncShadowBillingResult`
- `AsyncShadowBillingStatus`
- `AsyncShadowBillingServiceTests`

추가된 테이블:

- `async_shadow_ad_state`
- `async_shadow_billing_results`

Shadow consumer는 `click-billing-requested-events`를 읽는다.

```mermaid
flowchart TD
    Kafka["click-billing-requested-events"] --> Shadow["AsyncShadowBillingService"]
    Shadow --> Dedupe["processed_kafka_messages"]
    Shadow --> State["async_shadow_ad_state"]
    Shadow --> Result["async_shadow_billing_results"]
    Shadow --> Actual["ad_clicks actual status"]
```

처리 순서:

1. `outboxEventId`를 `processed_kafka_messages`에 insert한다.
2. 이미 처리한 메시지면 기존 shadow result를 반환한다.
3. 광고별 shadow state가 없으면 `ads.charged_amount` 기준으로 초기화한다.
4. shadow balance가 CPC 이상이면 shadow 결과를 `BILLED`로 계산하고 shadow balance를 차감한다.
5. 부족하면 `BUDGET_EXHAUSTED`로 계산한다.
6. 실제 동기 과금 결과인 `ad_clicks.status`와 비교해 `matched_actual`을 저장한다.

## Shadow가 하는 일과 하지 않는 일

하는 일:

- 비동기 과금이었다면 결과가 어떻게 나왔을지 계산
- 동기 과금 결과와 일치하는지 비교
- Kafka 중복 메시지에도 결과를 중복 생성하지 않음

하지 않는 일:

- 실제 광고 잔액 차감
- 실제 원장 생성
- 광고 상태 변경
- 환불 또는 보정

이 단계는 안전한 실험 단계다. 돈은 여전히 동기 과금 모델이 움직이고, shadow는 비교만 한다.

## 테스트한 시나리오

- 예산이 충분한 요청은 shadow `BILLED`가 되고 실제 `BILLED`와 match
- 같은 shadow 메시지를 두 번 처리해도 결과는 하나만 생성
- shadow balance가 소진되면 `BUDGET_EXHAUSTED` 계산
- shadow 결과와 실제 동기 결과가 다르면 `matched_actual=false`

전체 테스트 결과:

```text
./gradlew test
BUILD SUCCESSFUL
```

## 현재 한계

- CDC end-to-end는 Docker/Debezium 환경 파일까지 준비했고, 자동 통합 테스트는 아직 없다.
- Shadow state는 이벤트 순서가 동일하다는 전제에서 비교한다.
- 여러 shadow consumer 인스턴스가 같은 광고를 동시에 처리하는 상황은 아직 강화하지 않았다.
- Budget Reservation은 아직 실제 구현 전이다.

## 다음 단계

다음 단계는 Budget Reservation 준비다.

구현 순서:

1. `central_ad_wallet` 설계
2. `budget_reservations` 설계
3. reservation 발급/회수 service 구현
4. shadow billing이 reservation 기반으로 계산하도록 확장
5. 이후 일부 광고를 `ASYNC_ACTIVE`로 전환

이제 비동기 과금으로 가기 위한 비교 장치가 생겼다. 다음 단계부터는 실제 비동기 과금의 핵심인 "예산을 어떻게 안전하게 나눠줄 것인가"로 들어간다.
