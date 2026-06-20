# 비동기 결제 메시지 흐름 정리

비동기 결제 구조에서는 사용자의 클릭 요청을 받은 서버가 직접 결제를 확정하지 않고, 결제 요청 이벤트를 outbox에 저장한다. CDC가 outbox row를 Kafka로 발행하고, worker consumer가 메시지를 받아 실제 결제 트랜잭션을 수행한다.

## 목표 구조

```mermaid
flowchart LR
    User["Users"] --> AdServer["Ad Server"]
    AdServer --> OutboxDb["Outbox + Click DB<br/>PostgreSQL"]
    OutboxDb --> CDC["CDC / Debezium"]
    CDC --> Kafka["Kafka topic"]
    Kafka --> Worker["Billing Worker"]
    Worker --> BillingDb["Billing DB<br/>PostgreSQL"]
    Worker --> ClickHouse["ClickHouse<br/>analytics"]
    AdServer --> Redis["Redis<br/>serving counters"]
```

## 메시지 의미

worker가 결제를 수행하는 구조에서는 outbox event 이름이 중요하다.

- `CLICK_BILLING_REQUESTED`: 결제를 해달라는 요청
- `CLICK_BILLED`: 결제가 성공했다는 결과
- `CLICK_BILLING_REJECTED`: 예산 부족, 중복 클릭, 어뷰징 등으로 결제가 거절됐다는 결과

Ad Server는 `CLICK_BILLING_REQUESTED`를 outbox에 저장한다. Worker는 이 메시지를 소비해 결제를 수행하고, 결과 이벤트를 다시 outbox/Kafka로 발행한다.

## Worker 책임

Billing Worker는 단순 로그 적재기가 아니라 결제 트랜잭션의 주체가 된다.

필수 처리:

- message id 멱등성 확인
- click id 멱등성 확인
- budget reservation 또는 wallet 잔액 조건부 차감
- billing ledger 기록
- 결제 결과 저장
- Kafka offset은 DB commit 이후 commit

## 주의할 점

Ad Server가 이미 결제를 완료한 뒤 `CLICK_BILLED`를 outbox에 넣는 구조와, Worker가 결제를 수행하는 구조는 다르다.

현재 구현:

```text
Ad Server가 동기 결제
-> CLICK_BILLED outbox
-> consumer는 분석/Shadow 계산
```

목표 비동기 결제:

```text
Ad Server가 결제 요청만 저장
-> CLICK_BILLING_REQUESTED outbox
-> Worker가 실제 결제
-> CLICK_BILLED 또는 CLICK_BILLING_REJECTED 발행
```

비동기 결제에서는 Worker가 돈을 움직이므로, Worker 쪽 DB 트랜잭션과 멱등성이 가장 중요하다.
