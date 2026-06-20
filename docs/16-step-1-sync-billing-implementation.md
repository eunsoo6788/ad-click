# 1단계 구현 노트: 동기 과금 모델

비동기 과금으로 가기 전 기준답안이 되는 동기 과금 모델을 구현했다.

## 구현 범위

추가된 코드:

- `ClickBillingService`
- `ClickBillingResult`
- `ClickBillingStatus`
- `BillingReconciliationService`
- `BillingReconciliationMismatch`
- H2 기반 `schema.sql`
- 동기 과금 통합 테스트

추가된 테이블:

- `ads`
- `ad_clicks`
- `billing_ledger`

## 처리 흐름

```mermaid
sequenceDiagram
    participant Client
    participant Service as ClickBillingService
    participant DB

    Client->>Service: billClick(clickId, adId)
    Service->>DB: find ad
    Service->>DB: insert ad_clicks if click_id not exists

    alt duplicated click_id
        Service-->>Client: DUPLICATE
    else new click
        Service->>DB: conditional debit ads.balance_amount
        alt enough budget
            Service->>DB: insert CLICK_DEBIT ledger
            Service->>DB: mark click BILLED
            Service-->>Client: BILLED
        else budget exhausted
            Service->>DB: mark click REJECTED_BUDGET_EXHAUSTED
            Service-->>Client: BUDGET_EXHAUSTED
        end
    end
```

## 기술 선택

현재 단계에서는 `Spring JDBC + H2`를 사용했다.

선택 이유:

- 아직 Kafka, PostgreSQL, Testcontainers를 붙이기 전이므로 학습 루프가 빨라야 한다.
- SQL 조건부 업데이트와 유니크 제약을 직접 다루기 좋다.
- JPA dirty checking보다 과금 SQL을 명시적으로 드러낼 수 있다.

나중에 바꿀 부분:

- H2는 학습/테스트용이다.
- 실제 과금 기준 DB는 PostgreSQL로 전환한다.
- PostgreSQL 전환 시 `insert ... on conflict do nothing`과 partial index를 사용한다.
- 동시성 테스트는 Testcontainers PostgreSQL로 강화한다.

## 정합성 핵심

### 클릭 멱등성

`ad_clicks.click_id`에 unique index를 둔다. 같은 `click_id`가 다시 들어오면 `DUPLICATE`를 반환하고 원장을 추가하지 않는다.

### 조건부 잔액 차감

잔액 검증과 차감을 하나의 SQL update로 처리한다.

```sql
update ads
set
    balance_amount = balance_amount - cost_per_click,
    spent_amount = spent_amount + cost_per_click
where
    id = :ad_id
    and status = 'ACTIVE'
    and balance_amount >= cost_per_click
```

이 방식은 애플리케이션에서 `select balance` 후 `update balance`를 따로 수행하는 것보다 안전하다. DB가 같은 row에 대한 동시 update를 직렬화하기 때문이다.

### 원장 기록

과금 성공 시에만 `billing_ledger`에 `CLICK_DEBIT`를 기록한다. 예산 부족 클릭은 click row에는 남지만 과금 원장은 남기지 않는다.

### 예산 소진 상태 전이

차감 후 다음 클릭 비용을 감당할 수 없으면 광고 상태를 `PAUSED_BUDGET_EXHAUSTED`로 바꾼다.

## 테스트

검증한 시나리오:

- 같은 `click_id`를 101번 호출해도 과금 원장은 1건만 생성된다.
- 잔액 1,000원, CPC 100원 광고에 서로 다른 클릭 100건을 동시에 요청하면 10건만 과금된다.
- 동시 클릭 이후 광고 잔액은 0원이고 음수가 되지 않는다.
- 예산 소진 후 광고 상태는 `PAUSED_BUDGET_EXHAUSTED`가 된다.
- 광고 잔액과 원장 합계가 다르면 reconciliation이 mismatch를 탐지한다.

실행 결과:

```text
./gradlew test
BUILD SUCCESSFUL
```

## 현재 한계

- 아직 공개 API는 없다. service layer와 통합 테스트 중심이다.
- H2 기반이라 PostgreSQL의 실제 lock, partial index, `on conflict` 동작과 완전히 같지는 않다.
- 충전 API는 아직 없고 테스트 fixture가 `CHARGE` 원장을 직접 만든다.
- 광고 생성/관리 API는 아직 없다.
- 노출, 어뷰징, Kafka, Outbox는 다음 단계에서 붙인다.

## 다음 단계

2단계는 원장/잔액 검증 자동화 강화다.

할 일:

- reconciliation 쿼리를 운영 배치 형태로 분리한다.
- 중복 원장 탐지 쿼리를 추가한다.
- 음수 잔액 탐지 쿼리를 추가한다.
- 테스트마다 invariant 검증 헬퍼를 사용하게 정리한다.

그다음 3단계에서 Outbox를 붙이고, 4단계에서 Kafka 분석 파이프라인으로 넘어간다.
