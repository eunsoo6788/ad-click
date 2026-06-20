# 구현 로드맵

Spring Boot 기반으로 점진 구현한다. 현재 프로젝트는 기본 애플리케이션 골격만 있으므로, 먼저 돈과 정합성의 중심인 DB 모델과 클릭 트랜잭션부터 만든다.

## 1단계: 프로젝트 기반 정리

- Spring Data JDBC 또는 JPA 선택
- PostgreSQL 의존성 추가
- Flyway 도입
- Testcontainers 도입
- 공통 에러 응답과 API 패키지 구조 생성

권장 패키지:

- `ad`
- `exposure`
- `click`
- `billing`
- `abuse`
- `admin`
- `common`

## 2단계: 도메인과 스키마

- `advertisers`
- `ads`
- `ad_exposures`
- `ad_clicks`
- `billing_ledger`
- `abuse_decisions`
- `outbox_events`

이 단계에서 금액 check constraint와 유니크 인덱스를 반드시 포함한다.

## 3단계: 광고 충전과 상태 관리

- 광고 생성 API
- 광고 충전 API
- 광고 상태 변경 API
- 충전 멱등성
- 충전 원장 기록
- 상태 전이 검증

## 4단계: 노출 선택

- 활성 광고 후보 조회
- 최소 노출 우선 선택기 구현
- Redis 카운터 또는 임시 DB 카운터 구현
- 노출 이벤트 저장
- tracking token 생성

초기에는 Redis 없이 DB 기반으로 시작할 수 있다. 다만 균등성과 성능 테스트를 위해 선택기 인터페이스를 분리해 둔다.

## 5단계: 클릭 과금 트랜잭션

- tracking token 검증
- 클릭 멱등성 처리
- 조건부 잔액 차감
- 클릭 원장 기록
- 예산 소진 상태 전이
- 리다이렉트 응답

이 단계가 MVP의 중심이다.

## 6단계: 어뷰징 기본 룰

- 중복 클릭 차단
- exposure당 최초 클릭만 과금
- viewer/ad rate limit
- ip/ad rate limit
- 만료 token 차단
- reason code 기록

초기에는 Redis rate limiter를 붙이고, Redis가 없을 때는 보수적으로 동작하도록 한다.

## 7단계: 테스트 하네스

- 동시 클릭 테스트
- 멱등성 테스트
- 잔액 소진 테스트
- 노출 균등성 테스트
- 어뷰징 룰 테스트
- 원장/잔액 대조 테스트

테스트 하네스가 완료되어야 다음 단계로 넘어간다.

## 8단계: 분석 적재

- outbox 이벤트 저장
- outbox publisher
- ClickHouse 또는 다른 분석 저장소 적재
- 시간대별 노출/클릭 집계

분석 적재 실패가 클릭 과금 트랜잭션을 막지 않게 한다.

## 9단계: 운영 기능

- 광고별 잔액/소진 조회
- 클릭/노출 조회
- 어뷰징 reason code 대시보드
- 원장 대조 배치
- 알람

## 10단계: 빅테크급 확장 실습

MVP가 완성되면 같은 기능을 대용량 구조로 확장한다.

순서:

1. 광고 후보를 DB 조회에서 인메모리 snapshot으로 변경한다.
2. 노출 이벤트를 DB 동기 insert에서 Kafka 비동기 produce로 변경한다.
3. ClickHouse 적재 worker를 추가한다.
4. Redis 기반 노출 균등화 카운터와 rate limiter를 붙인다.
5. 클릭 과금 DB를 광고 ID 기준으로 shard할 수 있게 repository 경계를 나눈다.
6. 인기 광고 hot row 문제를 재현하고 wallet bucket 또는 budget reservation으로 완화한다.
7. outbox publisher 장애와 재처리를 테스트한다.
8. 대시보드와 알람을 붙인다.

이 단계의 목표는 "대용량 기술을 다 붙이는 것"이 아니라, 각 기술이 어떤 병목을 해결하는지 실험으로 확인하는 것이다.

## 기술 선택 메모

### Spring Data JDBC vs JPA

초기에는 Spring Data JDBC 또는 jOOQ가 과금 트랜잭션을 명시적으로 다루기 쉽다. JPA를 써도 되지만 조건부 update와 부분 인덱스 기반 멱등성은 SQL을 명확히 작성하는 편이 안전하다.

권장:

- 도메인 로직: Java service
- DB 접근: JDBC/jOOQ 또는 Spring Data JDBC
- 복잡한 과금 SQL: 명시적 SQL

### 금액 타입

- DB: `bigint`
- Java: `long` 또는 `Money` value object 내부의 `long`
- 부동소수점 사용 금지

### ID

- 외부 노출 ID: ULID 또는 UUID
- DB PK: UUID
- tracking token: `exposureId`, `adId`, `expiresAt`, nonce, HMAC signature

## 학습 순서

추천 학습 순서:

1. DB 트랜잭션과 유니크 제약으로 정확히 한 번 과금을 만든다.
2. 동시에 100개 클릭을 넣어 hot row lock을 눈으로 확인한다.
3. Redis rate limit을 붙여 DB에 도달하는 어뷰징 요청을 줄인다.
4. 노출 로그를 Kafka로 보내고 API 지연시간 변화를 측정한다.
5. ClickHouse에 이벤트를 적재하고 PostgreSQL 집계와 속도를 비교한다.
6. 광고 카탈로그 snapshot을 만들어 DB read path를 제거한다.
7. wallet shard나 reservation을 도입해 단일 row 병목을 줄인다.
8. 장애를 일부러 만들고 트러블슈팅 문서의 절차대로 복구한다.

## MVP 완료 정의

MVP는 아래가 모두 만족되면 완료로 본다.

- 광고를 생성하고 충전할 수 있다.
- 활성 광고가 균등하게 노출된다.
- 클릭 시 잔액이 트랜잭션으로 차감된다.
- 중복 클릭은 중복 과금되지 않는다.
- 잔액 소진 광고는 노출되지 않는다.
- 기본 어뷰징 룰이 과금 전에 실행된다.
- 동시성 테스트에서 잔액이 음수가 되지 않는다.
- 원장과 잔액 대조 테스트가 통과한다.
