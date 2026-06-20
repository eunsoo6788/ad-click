# 어뷰징 방어

어뷰징 방어는 클릭 과금을 보호하기 위한 다층 방어로 설계한다. 초기 목표는 명백한 반복/자동화 클릭을 막고, 의심 이벤트를 감사 가능하게 남기는 것이다.

## 방어 원칙

- 과금 전에 동기 룰로 빠르게 판단한다.
- 사후 분석으로 보정할 수 있게 클릭 원본과 판단 근거를 남긴다.
- 개인정보 원본 저장을 피하고 해시 또는 마스킹된 식별자를 사용한다.
- 차단 룰은 오탐 가능성을 고려해 단계적으로 강화한다.

## 식별 신호

초기 버전에서 사용할 신호:

- `viewer_key`: 1st-party 쿠키 또는 로그인 사용자 ID 해시
- `ip_hash`: IP 해시. 원본 IP는 최소 보관 또는 미보관
- `user_agent_hash`
- `ad_id`
- `exposure_id`
- `click_id`
- `referer`
- `slot_id`
- 클릭 시각
- 노출 후 클릭까지 걸린 시간

가능하면 `trackingToken`에 `exposure_id`, `ad_id`, 만료 시간, 서명을 포함해 조작을 막는다.

## 동기 차단 룰

클릭 API에서 과금 전에 즉시 평가한다.

### 중복 클릭

- 같은 `click_id`는 한 번만 과금한다.
- 같은 `exposure_id`에 여러 클릭이 들어오면 최초 1건만 과금한다.

권장 상태:

- 최초 클릭: `BILLABLE`
- 중복 클릭: `DUPLICATE`

### 과도한 반복 클릭

Redis rate limit 예시:

- 같은 `viewer_key_hash + ad_id`: 5분 1회 과금
- 같은 `ip_hash + ad_id`: 1분 3회 초과 시 거절
- 같은 `viewer_key_hash`: 1분 10회 초과 시 보류
- 같은 `ip_hash`: 1분 30회 초과 시 보류 또는 거절

임계값은 운영 데이터로 조정한다.

### 너무 빠른 클릭

노출 직후 비정상적으로 빠른 클릭은 자동화 가능성이 있다.

- `clicked_at - served_at < 300ms`: `PENDING_REVIEW` 또는 `REJECTED_ABUSE`

초기에는 완전 거절보다 보류로 시작하는 것을 권장한다.

### 만료된 노출

오래된 tracking token으로 들어온 클릭은 과금하지 않는다.

- 기본 만료 시간: 노출 후 24시간
- 만료 클릭 상태: `REJECTED_EXPIRED_EXPOSURE`

### 서명 검증 실패

tracking token 서명이 틀리면 조작된 요청으로 본다.

- 상태: `REJECTED_INVALID_TOKEN`
- 과금하지 않음

## 비동기 탐지

동기 룰을 통과한 클릭도 사후 분석 대상이다.

탐지 예시:

- 특정 IP 대역에서 여러 광고를 반복 클릭
- CTR이 비정상적으로 높은 블로그 지면
- 동일 user agent에서 대량 클릭
- 노출 없이 직접 클릭 URL 호출
- 목적지 리다이렉트 전 이탈 패턴

사후 어뷰징으로 판단되면 환불 원장을 추가한다.

## 상태와 reason code

권장 reason code:

- `OK`
- `DUPLICATE_CLICK_ID`
- `DUPLICATE_EXPOSURE_CLICK`
- `RATE_LIMIT_VIEWER_AD`
- `RATE_LIMIT_IP_AD`
- `RATE_LIMIT_VIEWER_GLOBAL`
- `RATE_LIMIT_IP_GLOBAL`
- `TOO_FAST_AFTER_EXPOSURE`
- `EXPOSURE_NOT_FOUND`
- `EXPOSURE_EXPIRED`
- `INVALID_TRACKING_TOKEN`
- `BUDGET_EXHAUSTED`
- `AD_NOT_ACTIVE`

## 개인정보와 보안

- IP와 user agent는 원본 대신 salt를 넣은 해시 저장을 우선한다.
- salt는 주기적으로 회전할 수 있어야 한다.
- 관리자 화면에는 원본 식별자가 노출되지 않게 한다.
- tracking token은 HMAC 서명으로 위조를 막는다.
- landing URL은 등록 시점에 검증해 open redirect를 막는다.

## 운영 지표

- 전체 클릭 대비 거절/보류 비율
- reason code별 거절 수
- 광고별 유효 클릭 수와 중복 클릭 수
- IP/viewer 단위 rate limit hit 수
- 환불 원장 금액
- 비정상 CTR 지면 목록

## 초기 정책값

초기값은 보수적으로 시작하고 운영 데이터로 조정한다.

| 룰 | 초기값 | 처리 |
| --- | ---: | --- |
| 같은 click_id | 무제한 재시도 | 최초만 과금 |
| 같은 exposure_id | 최초 클릭만 | 이후 중복 |
| viewer+ad | 5분 1회 | 거절 |
| ip+ad | 1분 3회 | 거절 |
| viewer 전체 | 1분 10회 | 보류 |
| ip 전체 | 1분 30회 | 보류 |
| 노출 후 클릭 | 300ms 미만 | 보류 |
| 노출 만료 | 24시간 | 거절 |
