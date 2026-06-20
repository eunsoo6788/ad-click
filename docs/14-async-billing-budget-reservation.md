# 비동기 과금과 Budget Reservation

비동기 과금은 클릭 요청을 즉시 DB 트랜잭션으로 차감하지 않고, Kafka 같은 로그에 넣은 뒤 consumer가 나중에 과금하는 방식이다. 대용량 트래픽에서는 처리량과 피크 흡수에 유리하지만, 돈이 걸린 시스템에서는 초과 과금과 중복 과금 위험이 커진다.

Budget Reservation은 이 위험을 줄이기 위해 중앙 예산을 작은 조각으로 미리 예약해 각 billing shard에 나눠주는 방식이다.

## 왜 단순 비동기 과금은 위험한가

가장 단순한 구조는 아래와 같다.

```mermaid
flowchart LR
    User["User click"] --> ClickApi["Click API"]
    ClickApi --> Kafka["Kafka click-events"]
    ClickApi --> Redirect["Redirect immediately"]
    Kafka --> Consumer["Billing consumer"]
    Consumer --> Wallet["Ad wallet DB"]
```

문제는 클릭 API가 redirect를 먼저 하고, 실제 과금은 나중에 일어난다는 점이다.

예를 들어 광고 잔액이 10,000원이고 CPC가 100원이라면 실제로 과금 가능한 클릭은 100건이다. 그런데 순간적으로 클릭 10,000건이 Kafka에 들어가면 consumer는 나중에 100건만 성공시키고 9,900건은 실패시켜야 한다.

이때 생기는 문제:

- 사용자는 이미 광고주 페이지로 이동했다.
- 광고주는 클릭이 발생했다고 생각할 수 있다.
- 리포트에는 클릭 이벤트가 있는데 과금은 실패할 수 있다.
- consumer 재시도로 중복 과금 위험이 생긴다.
- 예산 소진 시점과 클릭 처리 시점이 어긋난다.

그래서 단순 비동기 과금은 "빠르지만 돈의 경계가 흐려지는 구조"다.

## Budget Reservation의 핵심 아이디어

중앙 wallet의 전체 예산을 모든 클릭이 직접 차감하지 않는다. 대신 billing shard가 일정 금액을 미리 예약한다.

```mermaid
flowchart TD
    Central["Central Ad Wallet<br/>available: 1,000,000 KRW"] -->|reserve 100,000| R1["Reservation A<br/>billing-shard-1"]
    Central -->|reserve 100,000| R2["Reservation B<br/>billing-shard-2"]
    Central -->|reserve 100,000| R3["Reservation C<br/>billing-shard-3"]

    R1 --> C1["Click debit<br/>local fast path"]
    R2 --> C2["Click debit<br/>local fast path"]
    R3 --> C3["Click debit<br/>local fast path"]
```

중앙 wallet은 "아직 아무 shard에도 배정되지 않은 예산"을 관리한다. 각 reservation은 "이 shard가 클릭 과금에 사용할 수 있는 예산 한도"다.

불변식:

```text
광고 총 충전금 = 중앙 available + 모든 reservation remaining + 총 spent + 환불/조정 반영분
```

즉, shard가 예약받은 금액 안에서만 클릭을 처리하면 중앙 wallet을 매 클릭마다 잠그지 않아도 초과 지출을 통제할 수 있다.

## 전체 흐름

```mermaid
sequenceDiagram
    participant User
    participant ClickAPI
    participant Kafka
    participant BillingShard
    participant ReservationDB
    participant LedgerDB
    participant CentralWallet

    User->>ClickAPI: Click tracking URL
    ClickAPI->>ClickAPI: Validate token and sync abuse rules
    ClickAPI->>Kafka: Produce click event
    ClickAPI-->>User: Redirect

    Kafka->>BillingShard: Consume click event
    BillingShard->>ReservationDB: Check idempotency and reservation remaining

    alt reservation has enough budget
        BillingShard->>ReservationDB: Debit local reservation
        BillingShard->>LedgerDB: Insert CLICK_DEBIT ledger
        BillingShard-->>Kafka: Commit offset
    else reservation is low
        BillingShard->>CentralWallet: Request more reservation
        alt central wallet has budget
            CentralWallet-->>BillingShard: Grant reservation
            BillingShard->>ReservationDB: Debit local reservation
            BillingShard->>LedgerDB: Insert CLICK_DEBIT ledger
            BillingShard-->>Kafka: Commit offset
        else central budget exhausted
            BillingShard->>LedgerDB: Insert REJECTED_BUDGET_EXHAUSTED event
            BillingShard-->>Kafka: Commit offset
        end
    end
```

여기서 중요한 점은 Kafka offset commit이 과금 처리 성공 또는 명확한 거절 기록 이후에 일어나야 한다는 것이다. 그래야 consumer가 죽어도 같은 이벤트를 재처리할 수 있다.

## 데이터 모델

### central_ad_wallet

광고의 중앙 예산 상태다.

```sql
create table central_ad_wallet (
    ad_id uuid primary key,
    charged_amount bigint not null,
    available_amount bigint not null,
    reserved_amount bigint not null,
    spent_amount bigint not null,
    version bigint not null,
    updated_at timestamptz not null,
    constraint central_wallet_non_negative check (
        charged_amount >= 0
        and available_amount >= 0
        and reserved_amount >= 0
        and spent_amount >= 0
    )
);
```

### budget_reservations

shard별 예약 예산이다.

```sql
create table budget_reservations (
    id uuid primary key,
    ad_id uuid not null,
    shard_id varchar(100) not null,
    reserved_amount bigint not null,
    remaining_amount bigint not null,
    status varchar(40) not null,
    expires_at timestamptz not null,
    created_at timestamptz not null,
    updated_at timestamptz not null,
    constraint reservation_non_negative check (
        reserved_amount >= 0
        and remaining_amount >= 0
    )
);

create index idx_budget_reservations_ad_shard
    on budget_reservations(ad_id, shard_id, status);
```

### async_click_dedupe

Kafka 재처리와 producer retry를 고려한 멱등성 테이블이다.

```sql
create table async_click_dedupe (
    click_id varchar(160) primary key,
    ad_id uuid not null,
    status varchar(60) not null,
    ledger_id uuid,
    created_at timestamptz not null
);
```

### billing_ledger

기존 원장을 그대로 사용하되, reservation 정보를 추가할 수 있다.

```sql
alter table billing_ledger
    add column reservation_id uuid,
    add column source_event_id varchar(180);
```

## Reservation 발급

reservation 발급은 중앙 wallet에서 조건부 update로 처리한다.

```sql
update central_ad_wallet
set
    available_amount = available_amount - :reserve_amount,
    reserved_amount = reserved_amount + :reserve_amount,
    version = version + 1,
    updated_at = now()
where
    ad_id = :ad_id
    and available_amount >= :reserve_amount;
```

성공하면 `budget_reservations`에 row를 만든다. 실패하면 더 이상 예약할 중앙 예산이 없다는 뜻이다.

## Reservation 안에서 클릭 차감

consumer는 자신이 가진 reservation에서 클릭 비용을 차감한다.

```sql
update budget_reservations
set
    remaining_amount = remaining_amount - :cost_per_click,
    updated_at = now()
where
    id = :reservation_id
    and status = 'ACTIVE'
    and remaining_amount >= :cost_per_click;
```

성공하면 `CLICK_DEBIT` 원장을 쓴다. 실패하면 같은 shard의 다른 reservation을 찾거나 중앙 wallet에 추가 reservation을 요청한다.

## 멱등성 처리

비동기 구조에서는 중복 이벤트가 정상이다. Kafka producer retry, consumer crash, offset 재처리 때문에 같은 클릭 이벤트가 여러 번 들어올 수 있다.

처리 순서:

1. `async_click_dedupe`에 `click_id` insert를 시도한다.
2. 이미 있으면 기존 상태를 반환하고 추가 차감하지 않는다.
3. 새 클릭이면 reservation 차감을 시도한다.
4. 차감 성공 후 원장을 insert한다.
5. dedupe row에 `status=BILLED`, `ledger_id`를 기록한다.
6. Kafka offset을 commit한다.

```mermaid
flowchart TD
    A["Consume click event"] --> B["Insert click_id into dedupe"]
    B -->|conflict| C["Return existing result<br/>no debit"]
    B -->|insert ok| D["Debit reservation"]
    D -->|success| E["Insert ledger"]
    E --> F["Mark dedupe BILLED"]
    F --> G["Commit Kafka offset"]
    D -->|not enough budget| H["Request more reservation"]
    H -->|granted| D
    H -->|exhausted| I["Mark REJECTED_BUDGET_EXHAUSTED"]
    I --> G
```

## 정확한 원장 만들기

reservation 구조에서는 "중앙 wallet 차감"과 "클릭 원장"이 같은 row에서 일어나지 않는다. 그래서 reconciliation이 매우 중요하다.

정기적으로 아래를 검증한다.

```text
central.charged_amount
= central.available_amount
+ central.reserved_amount
+ central.spent_amount
- refund_adjustments
```

그리고 reservation 기준으로도 검증한다.

```text
central.reserved_amount
= sum(active reservation remaining)
+ sum(click debit amounts not yet settled)
```

실제 운영에서는 settled/active/expired 상태를 더 세밀하게 나눠야 한다.

## Reservation 만료와 회수

shard가 죽으면 예약된 예산이 사용되지 못한 채 묶일 수 있다. 그래서 reservation에는 만료 시간이 필요하다.

```mermaid
stateDiagram-v2
    [*] --> ACTIVE
    ACTIVE --> CONSUMED: remaining = 0
    ACTIVE --> EXPIRED: expires_at passed
    EXPIRED --> RETURNED: unused budget returned
    ACTIVE --> RETURNED: shard shutdown or rebalance
    CONSUMED --> SETTLED
    RETURNED --> SETTLED
    SETTLED --> [*]
```

회수 절차:

1. 만료된 reservation을 찾는다.
2. 더 이상 해당 shard가 처리 중인 클릭이 없는지 확인한다.
3. 남은 `remaining_amount`를 중앙 wallet의 `available_amount`로 돌린다.
4. reservation 상태를 `RETURNED`로 바꾼다.
5. 회수 원장을 남긴다.

## 초과 과금을 어떻게 막는가

Budget Reservation이 초과 과금을 막는 방식은 단순하다.

- 중앙 wallet은 이미 예약된 금액을 `available_amount`에서 뺀다.
- shard는 자기 reservation의 `remaining_amount` 안에서만 클릭을 차감한다.
- 어떤 shard도 중앙 available에 직접 손대지 않는다.
- reservation을 더 받으려면 중앙 wallet의 조건부 update를 통과해야 한다.

즉, 동시에 많은 shard가 움직여도 각 shard가 쓸 수 있는 한도가 미리 정해져 있다.

## trade-off

장점:

- 클릭 API를 빠르게 redirect할 수 있다.
- Kafka로 순간 트래픽을 흡수할 수 있다.
- 중앙 wallet hot row update 빈도를 줄인다.
- billing shard를 수평 확장하기 쉬워진다.

단점:

- 실시간 과금 확정이 늦어진다.
- reservation 회수, 만료, 정산이 필요하다.
- 리포트에 `clicked`, `bill_pending`, `billed`, `rejected` 상태 구분이 필요하다.
- 구현 난도가 동기 과금보다 훨씬 높다.

## 언제 도입할까

처음부터 이 구조로 가면 학습 난도가 너무 높다. 다음 증상이 실제로 보일 때 도입하는 것이 좋다.

- 클릭 API p99가 DB lock wait 때문에 나빠진다.
- 특정 인기 광고의 wallet row가 hot spot이 된다.
- 순간 클릭 피크를 DB가 흡수하지 못한다.
- Kafka 기반 이벤트 파이프라인과 reconciliation 체계가 이미 준비되어 있다.

학습 순서:

1. 동기 과금으로 정확한 원장 모델을 만든다.
2. Kafka에 클릭 이벤트를 복제해 분석용으로 흘린다.
3. 비동기 consumer를 만들되 실제 차감은 shadow mode로 검증한다.
4. reservation 테이블과 reconciliation을 추가한다.
5. 일부 광고만 feature flag로 비동기 과금을 켠다.
6. 장애 주입으로 중복 이벤트, consumer crash, reservation 만료를 검증한다.

## 핵심 결론

비동기 과금은 Kafka만 붙인다고 안전해지지 않는다.

안전한 비동기 과금에는 최소한 아래가 필요하다.

- 클릭 이벤트 멱등성
- shard별 reservation 한도
- 중앙 wallet 조건부 reservation 발급
- append-only billing ledger
- Kafka 재처리 가능한 consumer
- reservation 만료와 회수
- 정기 reconciliation
- pending/billed/rejected 상태가 분리된 리포트

이 구조를 이해하면 "대용량 처리량"과 "돈의 정합성"을 동시에 다루는 감각을 익힐 수 있다.
