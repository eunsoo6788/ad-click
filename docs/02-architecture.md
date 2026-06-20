# 아키텍처

## 컴포넌트

초기 구현은 하나의 Spring Boot 애플리케이션으로 시작한다. 다만 설계 기준은 빅테크급 트래픽까지 확장 가능하도록 읽기 경로, 돈이 걸린 쓰기 경로, 분석 경로를 분리한다.

```mermaid
flowchart LR
    Blog["Blog banner"] --> ServeApi["Ad serve API"]
    Blog --> ClickApi["Click API"]

    ServeApi --> AdSelector["Ad selector"]
    ServeApi --> ExposureLog["Exposure writer"]

    ClickApi --> AbuseGuard["Abuse guard"]
    AbuseGuard --> BillingTx["Billing transaction"]

    AdSelector --> Redis["Redis counters and rate limits"]
    BillingTx --> Oltp["OLTP DB"]
    ExposureLog --> Oltp

    Oltp --> Outbox["Outbox"]
    Outbox --> Analytics["Analytics store"]
```

## 빅테크급 확장 아키텍처

대용량 트래픽에서는 모든 요청이 하나의 애플리케이션과 하나의 DB를 거치면 빠르게 한계가 온다. 특히 노출 요청은 클릭보다 훨씬 많으므로, 노출 경로에서 DB 동기 쓰기를 제거하는 것이 첫 번째 확장 포인트다.

```mermaid
flowchart LR
    Browser["Blog browser"] --> Edge["CDN / Edge routing"]
    Edge --> ServeFleet["Ad serving fleet"]
    Edge --> ClickFleet["Click gateway fleet"]

    Catalog["Ad catalog snapshot"] --> ServeFleet
    ServeFleet --> Fairness["Redis / local counters"]
    ServeFleet --> ExposureTopic["Kafka exposure topic"]

    ClickFleet --> Risk["Sync abuse rules"]
    ClickFleet --> Idem["Idempotency store"]
    ClickFleet --> Billing["Billing service"]

    Billing --> Wallet["Sharded wallet DB"]
    Billing --> Ledger["Ledger DB"]
    Billing --> ClickTopic["Kafka click topic"]

    ExposureTopic --> Stream["Stream processors"]
    ClickTopic --> Stream
    Stream --> ClickHouse["ClickHouse analytics"]
    Stream --> Fraud["Async fraud detection"]

    Fraud --> Review["Refund / review workflow"]
```

핵심 분리:

- `Ad serving fleet`: 노출 요청을 처리한다. 광고 후보와 소재 메타데이터는 로컬 메모리 snapshot으로 읽는다.
- `Click gateway fleet`: 클릭 token 검증, 동기 어뷰징 룰, 멱등성 확인을 담당한다.
- `Billing service`: 잔액 차감과 원장 기록만 담당한다.
- `Kafka`: 노출/클릭 원본 이벤트를 버퍼링하고, 후속 처리의 backpressure를 흡수한다.
- `ClickHouse`: 리포팅과 분석에 최적화된 저장소로 사용한다.
- `Async fraud detection`: 느리지만 정교한 어뷰징 탐지를 비동기로 수행한다.

## 왜 경로를 나누는가

노출 API와 클릭 API는 성격이 다르다.

| 경로 | 우선순위 | 정합성 | 병목 | 해결 방식 |
| --- | --- | --- | --- | --- |
| 노출 | 지연시간, 처리량 | 이벤트 유실 최소화 | DB read/write | 인메모리 snapshot, Kafka 비동기 로그 |
| 클릭 | 정확한 과금 | 강한 정합성 | hot wallet row, 중복 요청 | 트랜잭션, 멱등성, shard |
| 분석 | 대량 집계 | eventual consistency | scan, group by | ClickHouse, materialized view |
| 어뷰징 | 빠른 차단 + 사후 정밀도 | 판단 근거 보존 | 고카디널리티 카운터 | Redis, stream processing |

초보 구현에서 흔한 실수는 노출과 클릭을 모두 같은 DB 트랜잭션 모델로 처리하는 것이다. 그렇게 만들면 노출 로그 insert가 전체 시스템의 최대 처리량을 결정해 버린다. 반대로 클릭 과금까지 비동기로 미루면 사용자 리다이렉트는 빨라지지만 정산 정합성이 약해진다.

## 저장소 역할

### OLTP DB

돈과 정합성이 걸린 기준 저장소다.

- 광고 마스터
- 광고 잔액
- 클릭 이벤트
- 클릭 과금 원장
- 노출 이벤트 원본
- 멱등성 키
- 어뷰징 판정 결과
- 아웃박스 이벤트

권장 후보는 PostgreSQL이다. 행 잠금, 조건부 업데이트, 유니크 제약, 트랜잭션, 감사 쿼리에 강하다.

대용량에서는 하나의 PostgreSQL 인스턴스에 모든 광고 잔액을 두지 않는다.

- 광고 ID 또는 wallet ID 기준 shard를 둔다.
- 인기 광고의 잔액 row가 hot spot이 되면 wallet bucket을 여러 개로 나눈다.
- 충전/환불/소진 판정은 최종 원장 기준으로 reconciliation한다.
- 관리자 조회는 replica 또는 read model을 사용한다.

### Redis

빠른 읽기/쓰기와 단기 상태에 사용한다.

- 광고별 최근 노출 카운터
- 라운드 로빈 포인터 또는 선택 스코어
- IP/사용자/광고 단위 rate limit
- 중복 클릭 단기 캐시

Redis는 성능 최적화 계층이며 과금 정합성의 최종 근거가 아니다.

Redis로 해결하는 문제:

- 매 노출 요청마다 DB에서 카운트를 세는 비용 제거
- rate limit을 DB row lock 없이 처리
- 짧은 시간 동안의 중복 클릭을 빠르게 걸러 DB 부하 감소

Redis가 해결하지 못하는 문제:

- 영구 원장 보존
- 정확한 과금 정합성
- 장애 후 완전한 감사 근거

따라서 Redis 판단은 "빠른 방어선"이고, 최종 과금 여부는 DB 멱등성과 원장이 결정한다.

### Kafka

대용량 노출/클릭 이벤트는 Kafka 같은 로그 기반 메시지 시스템으로 흘린다.

Kafka로 해결하는 문제:

- 노출 API가 분석 DB insert 지연에 묶이지 않는다.
- 소비자가 느려져도 topic lag로 버퍼링할 수 있다.
- ClickHouse 적재, 어뷰징 분석, 리포트 생성을 독립적으로 확장할 수 있다.
- 장애 후 offset 기준으로 재처리할 수 있다.

주의할 점:

- Kafka는 과금 트랜잭션 자체를 대신하지 않는다.
- producer retry로 중복 이벤트가 생길 수 있으므로 downstream은 멱등 처리해야 한다.
- partition key를 잘못 잡으면 특정 광고나 슬롯이 한 partition에 몰린다.

### Analytics Store

분석성 집계를 비동기로 저장한다.

- 시간대별 노출/클릭/CTR
- 지면별 통계
- 어뷰징 패턴 분석
- 광고주 리포트

프로젝트명이 `click-house`인 만큼 ClickHouse를 분석 저장소로 쓰기 좋다. 단, 클릭 과금의 기준 원장은 ClickHouse가 아니라 OLTP DB에 둔다.

ClickHouse로 해결하는 문제:

- 수십억 건 이벤트에서 시간대별 count, CTR, reason code 집계를 빠르게 수행
- 원본 이벤트 append와 컬럼 기반 압축
- 광고주/슬롯/시간 차원 분석

ClickHouse가 맞지 않는 문제:

- 클릭 과금 트랜잭션
- row 단위 잔액 update
- 강한 멱등성 제약

이 구분은 중요하다. ClickHouse는 이름 그대로 이 프로젝트의 핵심 분석 저장소가 될 수 있지만, 돈의 기준 장부는 아니다.

## 요청 흐름

### 노출 요청

1. 블로그가 배너 슬롯 정보를 포함해 노출 API를 호출한다.
2. 서버가 인메모리 광고 카탈로그에서 활성 후보를 조회한다.
3. 예산 소진 광고와 정책상 제외 광고를 제거한다.
4. 균등화 알고리즘으로 광고를 선택한다.
5. 노출 이벤트를 Kafka 또는 비동기 버퍼에 기록한다.
6. 광고 클릭 추적 URL과 소재 정보를 반환한다.

학습용 MVP에서는 DB에 노출 이벤트를 동기 저장해도 된다. 빅테크급 트래픽에서는 노출 로그를 동기 DB insert로 처리하지 않는다. 대신 signed tracking token에 `exposure_id`, `ad_id`, 만료 시각을 넣어 클릭 검증에 필요한 최소 근거를 만든다.

### 클릭 요청

1. 사용자가 클릭 추적 URL을 호출한다.
2. 클릭 식별자와 노출 식별자를 검증한다.
3. 어뷰징 룰을 평가한다.
4. 유효 클릭이면 DB 트랜잭션 안에서 클릭 이벤트, 원장, 잔액 차감을 함께 처리한다.
5. 목적지 URL로 리다이렉트한다.

클릭 API는 사용자 경험 때문에 빠르게 응답해야 한다. 다만 과금 실패를 숨기면 정산 문제가 생기므로, 과금 트랜잭션은 리다이렉트 전에 완료하는 것을 기본으로 한다.

초대형 트래픽에서 클릭 경로는 다음 두 방식 중 선택한다.

- 동기 과금 후 redirect: 정산 정확성이 높고 이해하기 쉽다. 클릭 지연시간이 DB 상태에 영향을 받는다.
- 승인 예약 후 redirect, 비동기 확정: 지연시간은 낮지만 pending/refund/reconciliation 설계가 필요하다.

이 프로젝트의 학습 기준은 먼저 동기 과금 후 redirect를 구현한다. 이후 hot row 병목을 공부하기 위해 budget reservation과 wallet shard를 확장 과제로 둔다.

## 일관성 원칙

- 광고 잔액은 OLTP DB의 `ads.balance_amount` 또는 별도 wallet 테이블을 기준으로 한다.
- 클릭 이벤트와 과금 원장은 같은 트랜잭션에서 생성한다.
- `click_id` 또는 `idempotency_key`에 유니크 제약을 둔다.
- 잔액 차감은 조건부 업데이트로 처리한다.
- 분석 저장소는 지연 반영될 수 있지만, 과금/정산 판단에는 사용하지 않는다.

## 확장 경계

트래픽이 늘어나면 다음 순서로 분리한다.

1. 노출 선택 캐시와 광고 후보 캐시 분리
2. 클릭 API와 관리자 API 분리
3. 이벤트 아웃박스 워커 분리
4. 분석 적재 파이프라인 분리
5. 어뷰징 탐지 비동기 보강
6. 광고 카탈로그 snapshot 배포
7. wallet shard와 budget reservation 도입
8. 리전별 active-active serving, 단일 writer billing 또는 shard-local writer 구성
