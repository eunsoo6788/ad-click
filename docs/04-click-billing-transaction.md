# 클릭 과금 트랜잭션

클릭 과금은 이 서버에서 가장 중요한 경계다. 한 클릭이 두 번 과금되거나, 잔액보다 더 많이 차감되거나, 클릭 이벤트는 있는데 원장이 없는 상태가 생기면 안 된다.

## 트랜잭션 목표

- 유효 클릭은 정확히 한 번만 과금한다.
- 같은 `click_id`가 여러 번 들어와도 최초 한 번만 차감한다.
- 동시에 여러 클릭이 들어와도 광고 잔액은 음수가 되지 않는다.
- 클릭 이벤트, 원장, 광고 잔액은 같은 DB 트랜잭션에서 정합성을 가진다.

## 권장 처리 순서

```mermaid
sequenceDiagram
    participant Client
    participant API
    participant AbuseGuard
    participant DB

    Client->>API: GET /click/{trackingToken}
    API->>DB: Load exposure and ad
    API->>AbuseGuard: Evaluate request
    AbuseGuard-->>API: BILLABLE or REJECTED

    alt rejected
        API->>DB: Insert click(status=REJECTED_*)
        API-->>Client: Redirect or block page
    else billable
        API->>DB: Begin transaction
        API->>DB: Insert click(click_id unique, status=BILLABLE)
        API->>DB: Conditional debit ad balance
        API->>DB: Insert billing ledger
        API->>DB: Update ad status if exhausted
        API->>DB: Commit
        API-->>Client: Redirect landing_url
    end
```

## SQL 패턴

### 1. 클릭 멱등성 확보

`click_id`에 유니크 제약을 둔다.

```sql
insert into ad_clicks (
    click_id,
    exposure_id,
    ad_id,
    status,
    clicked_at
) values (
    :click_id,
    :exposure_id,
    :ad_id,
    'BILLABLE',
    now()
)
on conflict (click_id) do nothing;
```

영향 row가 0이면 이미 처리된 클릭이므로 추가 과금 없이 기존 결과를 반환한다.

### 2. 조건부 잔액 차감

```sql
update ads
set
    balance_amount = balance_amount - cost_per_click,
    spent_amount = spent_amount + cost_per_click,
    status = case
        when balance_amount - cost_per_click < cost_per_click
        then 'PAUSED_BUDGET_EXHAUSTED'
        else status
    end,
    updated_at = now()
where
    id = :ad_id
    and status = 'ACTIVE'
    and balance_amount >= cost_per_click
returning cost_per_click, balance_amount;
```

영향 row가 0이면 잔액 부족 또는 광고 비활성이다. 이 경우 클릭 상태를 `REJECTED_BUDGET_EXHAUSTED`로 바꾸고 과금 원장을 만들지 않는다.

### 3. 원장 기록

```sql
insert into billing_ledger (
    ad_id,
    click_id,
    type,
    amount,
    balance_after,
    created_at
) values (
    :ad_id,
    :click_id,
    'CLICK_DEBIT',
    :cost_per_click,
    :balance_after,
    now()
);
```

클릭 차감 원장에는 양수 금액을 저장하되, 타입으로 차감임을 구분한다. 또는 차감은 음수로 저장하는 방식도 가능하다. 팀 내 표준을 하나로 고정해야 한다.

## 격리 수준

초기 권장은 `READ COMMITTED`와 조건부 업데이트다.

이 방식은 광고 row에 대한 update lock을 활용하므로 동시 클릭에서도 `balance_amount >= cost_per_click` 조건이 깨지는 차감을 막을 수 있다. 더 강한 보장이 필요하면 특정 트랜잭션에 `SELECT ... FOR UPDATE`를 사용할 수 있다.

## 실패 처리

### 클릭 insert 성공 후 잔액 차감 실패

같은 트랜잭션 안에서 클릭 상태를 `REJECTED_BUDGET_EXHAUSTED`로 변경하고 commit한다. 과금 원장은 남기지 않는다.

### 원장 insert 실패

트랜잭션 전체를 rollback한다. 클릭 insert와 잔액 차감도 함께 취소되어야 한다.

### commit 후 리다이렉트 실패

과금은 이미 완료된 상태다. 사용자가 재시도하면 같은 `click_id`로 멱등 처리되어 중복 과금되지 않아야 한다.

## 보정과 환불

어뷰징이 사후 발견된 경우 원장을 수정하지 않는다. 다음 절차를 따른다.

1. 클릭 상태를 `REFUNDED` 또는 별도 보정 상태로 표시한다.
2. `billing_ledger`에 `REFUND` row를 추가한다.
3. 광고 잔액을 환불 금액만큼 증가시킨다.
4. 감사 로그에 보정 사유를 남긴다.

## 불변 조건

테스트와 운영 모니터링에서 아래 조건을 계속 검증한다.

- 광고별 `spent_amount`는 `CLICK_DEBIT - REFUND` 원장 합계와 일치한다.
- 광고별 `balance_amount`는 `CHARGE - CLICK_DEBIT + REFUND + ADJUSTMENT` 원장 합계와 일치한다.
- `ad_clicks.click_id`는 유니크하다.
- `billing_ledger.click_id`는 클릭 차감 타입에서 유니크하다.
- 잔액은 음수가 될 수 없다.
