# 2단계 구현 노트: Reconciliation 자동화

2단계에서는 1단계의 단순 balance mismatch 검사를 검증 리포트 형태로 확장했다. 목표는 비동기 과금으로 넘어가기 전에 "돈이 틀어진 상태"를 자동으로 발견하는 안전망을 만드는 것이다.

## 구현 범위

추가된 코드:

- `BillingReconciliationReport`
- `BillingReconciliationIssue`
- `BillingReconciliationIssueType`
- 확장된 `BillingReconciliationService.validate()`
- `BillingReconciliationServiceTests`

기존 테스트 변경:

- 정상 과금 테스트 종료 시 `reconciliationService.validate().healthy()`를 확인한다.
- balance mismatch 테스트가 리포트 issue도 검증한다.

## 왜 필요한가

비동기 과금에서는 아래 상황이 정상적으로 발생할 수 있다.

- Kafka event 중복 소비
- consumer crash 후 재처리
- ledger insert 후 offset commit 실패
- 클릭 상태 업데이트와 원장 기록 사이의 일시적 불일치
- reservation 만료/회수 타이밍 경합

따라서 "요청이 성공했다"만으로는 충분하지 않다. 주기적으로 원장, 클릭 상태, 잔액 캐시를 대조해야 한다.

## 검증 리포트

`BillingReconciliationReport`는 검사 시각과 issue 목록을 가진다.

```java
public record BillingReconciliationReport(
        Instant checkedAt,
        List<BillingReconciliationIssue> issues
)
```

주요 메서드:

- `healthy()`: issue가 없으면 true
- `count(type)`: 특정 issue type 개수
- `issuesOfType(type)`: 특정 issue type 목록

## Issue Type

현재 구현한 issue type:

| Type | 의미 |
| --- | --- |
| `BALANCE_MISMATCH` | `ads.balance_amount`와 원장 합계가 다름 |
| `SPENT_AMOUNT_MISMATCH` | `ads.spent_amount`와 debit/refund 원장 합계가 다름 |
| `DUPLICATE_CLICK_DEBIT` | 같은 `click_id`에 `CLICK_DEBIT` 원장이 2개 이상 |
| `BILLED_CLICK_WITHOUT_DEBIT` | 클릭 상태는 `BILLED`인데 차감 원장이 없음 |
| `DEBIT_WITHOUT_BILLED_CLICK` | 차감 원장은 있는데 `BILLED` 클릭이 없음 |
| `NEGATIVE_AD_AMOUNT` | 광고 금액 컬럼이 음수 |
| `UNKNOWN_LEDGER_TYPE` | 알 수 없는 원장 타입 |

## 검사 흐름

```mermaid
flowchart TD
    A["validate()"] --> B["Balance mismatch"]
    A --> C["Spent mismatch"]
    A --> D["Duplicate click debit"]
    A --> E["Billed click without debit"]
    A --> F["Debit without billed click"]
    A --> G["Negative ad amount"]
    A --> H["Unknown ledger type"]

    B --> I["ReconciliationReport"]
    C --> I
    D --> I
    E --> I
    F --> I
    G --> I
    H --> I
```

## 정상 상태 기준

정상 과금 후 아래가 모두 만족되어야 한다.

- 광고 잔액과 원장 합계가 일치한다.
- 광고 spent와 `CLICK_DEBIT - REFUND` 합계가 일치한다.
- `BILLED` 클릭마다 `CLICK_DEBIT` 원장이 1개 있다.
- `CLICK_DEBIT` 원장마다 대응되는 `BILLED` 클릭이 있다.
- 같은 `click_id`로 차감 원장이 2개 이상 있지 않다.
- 알 수 없는 원장 타입이 없다.

## 테스트한 시나리오

정상:

- `BILLED` 클릭 1건과 `CLICK_DEBIT` 원장 1건이 있을 때 report가 healthy다.
- 기존 중복 클릭/동시 클릭 테스트 후 report가 healthy다.

비정상:

- 저장 잔액이 원장 합계와 다르면 `BALANCE_MISMATCH`
- 저장 spent가 원장 spent와 다르면 `SPENT_AMOUNT_MISMATCH`
- `BILLED` 클릭에 차감 원장이 없으면 `BILLED_CLICK_WITHOUT_DEBIT`
- 차감 원장에 대응되는 `BILLED` 클릭이 없으면 `DEBIT_WITHOUT_BILLED_CLICK`
- DB 방어선을 우회해 중복 차감 원장을 넣으면 `DUPLICATE_CLICK_DEBIT`
- 알 수 없는 원장 타입을 넣으면 `UNKNOWN_LEDGER_TYPE`

실행 결과:

```text
./gradlew test
BUILD SUCCESSFUL
```

## 자동 복구는 아직 하지 않는다

이번 단계는 탐지 자동화까지만 구현했다. 자동 repair는 아직 하지 않는다.

이유:

- 원장이 맞고 balance만 틀린 경우는 자동 재계산 가능하다.
- 원장이 누락되었거나 중복된 경우는 클릭 이벤트, 요청 로그, outbox event 같은 증거가 필요하다.
- 원인을 모르는 상태에서 자동 보정하면 돈이 더 크게 틀어질 수 있다.

따라서 다음 확장에서는 `dry-run`과 `repair` 모드를 분리한다.

## 다음 단계와 연결

3단계는 Outbox다.

2단계가 먼저 필요한 이유:

- Outbox publisher는 중복 발행할 수 있다.
- Kafka consumer는 같은 이벤트를 여러 번 받을 수 있다.
- 비동기 경로는 eventually consistent라 중간 상태가 생긴다.

Reconciliation이 있어야 Outbox와 Kafka를 붙인 뒤에도 "결국 돈이 맞는지"를 검증할 수 있다.
