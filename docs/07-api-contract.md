# API 계약 초안

초기 API는 블로그 배너 호출용 공개 API와 운영자/광고주용 관리 API로 나눈다.

## 공개 API

### 광고 노출 요청

`POST /api/v1/ad-slots/{slotId}/serve`

요청:

```json
{
  "publisherId": "blog-123",
  "requestId": "req-018f0b91",
  "viewerKey": "anonymous-cookie-id",
  "pageUrl": "https://blog.example.com/posts/1",
  "referer": "https://search.example.com"
}
```

응답:

```json
{
  "exposureId": "exp_01J...",
  "adId": "ad_01J...",
  "title": "광고 제목",
  "imageUrl": "https://cdn.example.com/ad.png",
  "landingUrl": "https://advertiser.example.com",
  "clickUrl": "https://ads.example.com/api/v1/click/tk_...",
  "expiresAt": "2026-06-13T10:00:00Z"
}
```

응답 없음:

```json
{
  "code": "NO_FILL",
  "message": "No eligible ad"
}
```

노출 API는 광고가 없을 수 있으므로 `204 No Content`도 가능하다. 클라이언트 구현 편의를 위해 JSON 에러를 반환할지 `204`를 반환할지는 하나로 정한다.

### 클릭 추적

`GET /api/v1/click/{trackingToken}`

동작:

- tracking token 검증
- 클릭 이벤트 기록
- 어뷰징 검사
- 유효 클릭 과금
- 광고 landing URL로 `302 Found`

응답:

- 성공 또는 과금 제외 후 허용: `302 Location: {landingUrl}`
- 토큰 조작/위험 요청: `400` 또는 안전한 차단 페이지

사용자를 광고주 페이지로 보내는 경험이 중요하므로, 중복 클릭이나 예산 소진 클릭도 기본적으로 landing URL로 보낼 수 있다. 단, 과금은 하지 않는다.

## 관리자 API

### 광고 생성

`POST /api/v1/admin/ads`

```json
{
  "advertiserId": "adv_01J...",
  "title": "광고 제목",
  "imageUrl": "https://cdn.example.com/ad.png",
  "landingUrl": "https://advertiser.example.com",
  "costPerClick": 100,
  "startAt": "2026-06-13T00:00:00Z",
  "endAt": "2026-07-13T00:00:00Z"
}
```

### 광고 충전

`POST /api/v1/admin/ads/{adId}/charges`

```json
{
  "amount": 100000,
  "requestId": "charge-20260613-001",
  "memo": "초기 충전"
}
```

처리:

- 충전 원장 `CHARGE` 생성
- `charged_amount`, `balance_amount` 증가
- 예산 소진 상태였다면 기간 조건을 확인한 뒤 `ACTIVE`로 복구 가능

### 광고 상태 변경

`PATCH /api/v1/admin/ads/{adId}/status`

```json
{
  "status": "PAUSED_BY_OWNER",
  "reason": "광고주 요청"
}
```

### 광고 조회

`GET /api/v1/admin/ads/{adId}`

응답에는 잔액, 소진 금액, 상태, 최근 노출/클릭 지표를 포함한다.

### 원장 조회

`GET /api/v1/admin/ads/{adId}/ledger`

정산과 감사 용도이므로 페이징과 기간 필터를 지원한다.

### 어뷰징 판단 조회

`GET /api/v1/admin/clicks?adId={adId}&status=REJECTED_ABUSE`

reason code, 요청 해시, 클릭 시각, 노출 시각을 포함한다.

## 멱등성

### 노출

`requestId`가 같은 노출 요청을 멱등 처리할지 정책이 필요하다.

초기 권장:

- 같은 `requestId`가 짧은 시간 안에 재시도되면 같은 `exposureId`와 광고를 반환한다.
- `requestId`가 없으면 매 요청을 새 노출로 본다.

### 클릭

클릭은 반드시 멱등 처리한다.

기준:

- tracking token 내부의 `click_id`
- 또는 `exposure_id` 단위 최초 클릭 제약

## 에러 코드

공개 API:

- `NO_FILL`
- `INVALID_TRACKING_TOKEN`
- `EXPIRED_TRACKING_TOKEN`
- `AD_NOT_AVAILABLE`

관리 API:

- `AD_NOT_FOUND`
- `INVALID_BUDGET_AMOUNT`
- `INVALID_CPC`
- `INVALID_STATUS_TRANSITION`
- `DUPLICATE_REQUEST_ID`

## 보안

- 관리자 API는 인증/인가가 필수다.
- 공개 API는 CORS 허용 도메인을 제한한다.
- 클릭 URL token은 서명과 만료 시간을 포함한다.
- landing URL은 등록 시 whitelist/URL validation을 통과해야 한다.
