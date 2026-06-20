# 도메인 모델과 상태

## 핵심 엔티티

### Advertiser

광고주 계정이다.

주요 속성:

- `id`
- `name`
- `status`
- `created_at`
- `updated_at`

### Ad

노출과 과금의 중심 단위다.

주요 속성:

- `id`
- `advertiser_id`
- `title`
- `image_url`
- `landing_url`
- `cost_per_click`
- `charged_amount`
- `spent_amount`
- `balance_amount`
- `status`
- `start_at`
- `end_at`
- `created_at`
- `updated_at`

`balance_amount`는 `charged_amount - spent_amount`로 계산할 수도 있고 별도 컬럼으로 둘 수도 있다. 성능과 동시성 처리를 단순화하려면 별도 컬럼을 두고 원장과 대조하는 방식을 권장한다.

### Exposure

광고가 블로그 배너에 내려간 사건이다.

주요 속성:

- `id`
- `ad_id`
- `slot_id`
- `publisher_id`
- `request_id`
- `viewer_key_hash`
- `ip_hash`
- `user_agent_hash`
- `served_at`

### Click

사용자가 광고를 클릭한 사건이다.

주요 속성:

- `id`
- `click_id`
- `exposure_id`
- `ad_id`
- `status`
- `decision_reason`
- `ip_hash`
- `viewer_key_hash`
- `user_agent_hash`
- `clicked_at`

상태는 과금 가능성 중심으로 둔다.

- `BILLABLE`
- `DUPLICATE`
- `REJECTED_ABUSE`
- `REJECTED_NO_EXPOSURE`
- `REJECTED_BUDGET_EXHAUSTED`
- `PENDING_REVIEW`

### BillingLedger

돈의 변화가 기록되는 원장이다.

주요 속성:

- `id`
- `ad_id`
- `click_id`
- `type`
- `amount`
- `balance_after`
- `created_at`

원장은 append-only가 원칙이다. 잘못된 과금은 기존 row를 수정하지 않고 보정 거래를 추가한다.

원장 타입:

- `CHARGE`: 광고 충전
- `CLICK_DEBIT`: 클릭 과금 차감
- `REFUND`: 환불 또는 보정
- `ADJUSTMENT`: 운영자 조정

### AbuseDecision

어뷰징 판단 결과다.

주요 속성:

- `id`
- `click_id`
- `ad_id`
- `decision`
- `reason_code`
- `score`
- `details_json`
- `created_at`

## 광고 상태

```mermaid
stateDiagram-v2
    [*] --> DRAFT
    DRAFT --> ACTIVE: approve and charge
    ACTIVE --> PAUSED_BY_OWNER: owner pause
    PAUSED_BY_OWNER --> ACTIVE: resume
    ACTIVE --> PAUSED_BUDGET_EXHAUSTED: balance < CPC
    PAUSED_BUDGET_EXHAUSTED --> ACTIVE: recharge
    ACTIVE --> ENDED: end_at passed
    PAUSED_BY_OWNER --> ENDED: end
    PAUSED_BUDGET_EXHAUSTED --> ENDED: end
    ENDED --> [*]
```

## 금액 규칙

- 모든 금액은 정수 최소 통화 단위로 저장한다. 예: 원화라면 `KRW 1` 단위.
- `cost_per_click > 0`이어야 한다.
- `charged_amount >= spent_amount`를 유지한다.
- `balance_amount >= 0`을 유지한다.
- 클릭 과금 후 `balance_amount < cost_per_click`이면 광고 상태를 예산 소진으로 바꾼다.

## 식별자 규칙

- `request_id`: 노출 요청 멱등성 또는 추적용 식별자.
- `exposure_id`: 서버가 발급한 노출 식별자.
- `click_id`: 클라이언트 또는 서버가 생성한 클릭 멱등성 키. 클릭 추적 URL에 포함하거나 서버에서 요청 지문 기반으로 생성할 수 있다.
- `viewer_key`: 로그인 사용자가 없다면 쿠키 기반 익명 식별자. 원본은 저장하지 않고 해시 저장을 권장한다.

## 감사 원칙

- 잔액 변경은 반드시 원장에 근거가 있어야 한다.
- 클릭 이벤트는 과금 여부와 무관하게 남긴다.
- 어뷰징으로 거절된 클릭도 남긴다.
- 개인정보 또는 준식별자는 원본 저장을 피하고 해시/마스킹한다.
