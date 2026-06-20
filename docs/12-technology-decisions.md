# 기술 선택 이유와 학습 포인트

이 문서는 각 기술을 왜 선택하는지, 어떤 문제를 해결하는지, 대신 어떤 복잡도를 가져오는지 설명한다. 기술은 멋져 보여서 붙이는 것이 아니라 병목과 실패 모드를 해결하기 위해 선택한다.

## Spring Boot

선택 이유:

- Java 생태계에서 웹 API, 트랜잭션, DB 접근, 테스트 도구가 안정적이다.
- 현재 프로젝트가 이미 Spring Boot 기반이다.
- 학습할 때 HTTP API, service layer, transaction boundary를 명확히 나누기 좋다.

해결하는 문제:

- API 서버 구조화
- 트랜잭션 선언
- dependency injection
- 테스트 컨텍스트 구성
- 운영 설정 관리

주의할 점:

- Spring이 트랜잭션을 알아서 완벽히 해결해 주지 않는다.
- `@Transactional` 경계 안에서 어떤 SQL이 실행되는지 이해해야 한다.
- JPA dirty checking에 과금 로직을 숨기면 조건부 update와 멱등성 처리가 흐려질 수 있다.

학습 포인트:

- controller는 얇게 유지한다.
- 과금은 service method 하나에 트랜잭션 경계를 둔다.
- 외부 시스템 호출은 DB 트랜잭션 안에 오래 넣지 않는다.

## PostgreSQL

선택 이유:

- 클릭 과금에는 강한 트랜잭션과 유니크 제약이 필요하다.
- 조건부 update로 음수 잔액을 막기 좋다.
- partial index, check constraint, row lock 등 정합성 도구가 풍부하다.

해결하는 문제:

- 중복 클릭 방지
- 잔액 초과 차감 방지
- 원장 감사
- 충전 요청 멱등성
- 보정/환불 기록

대표 패턴:

```sql
update ads
set balance_amount = balance_amount - cost_per_click
where id = :ad_id
  and balance_amount >= cost_per_click;
```

이 SQL은 애플리케이션에서 먼저 잔액을 읽고 나중에 차감하는 방식보다 안전하다. 검사와 차감이 DB 안에서 하나의 write로 처리되기 때문이다.

주의할 점:

- 인기 광고 하나에 클릭이 몰리면 row lock이 병목이 된다.
- connection pool이 작으면 대기 시간이 늘고, 너무 크면 DB가 버티지 못한다.
- 긴 트랜잭션은 lock wait를 키운다.

학습 포인트:

- `EXPLAIN ANALYZE`로 쿼리 계획을 본다.
- lock wait와 deadlock을 관찰한다.
- 유니크 제약은 비즈니스 로직의 마지막 방어선이다.

## Redis

선택 이유:

- 초당 많은 rate limit과 카운터 업데이트를 낮은 지연시간으로 처리할 수 있다.
- 노출 균등화에 필요한 짧은 시간 창 카운터에 적합하다.
- 중복 클릭을 DB 전에 빠르게 걸러낼 수 있다.

해결하는 문제:

- DB에 도달하는 어뷰징 요청 감소
- 노출 카운터 집계 비용 감소
- global lock 없이 빠른 점수 업데이트

주의할 점:

- Redis는 영구 원장이 아니다.
- 장애나 eviction으로 데이터가 사라질 수 있다.
- hot key가 생기면 Redis도 병목이 된다.

학습 포인트:

- rate limiter는 fixed window, sliding window, token bucket 차이를 비교한다.
- Lua script로 read-modify-write를 원자화한다.
- Redis 장애 시 fail-open과 fail-closed 정책을 선택한다.

## Kafka

선택 이유:

- 노출/클릭 이벤트를 대량으로 받아 downstream 처리와 분리한다.
- consumer가 느려져도 producer 요청 경로를 보호한다.
- offset 기반 재처리가 가능하다.

해결하는 문제:

- 노출 API가 ClickHouse insert에 묶이는 문제
- 분석/어뷰징/리포트 소비자가 서로 영향을 주는 문제
- 일시적 downstream 장애 흡수

주의할 점:

- Kafka는 중복 이벤트가 생길 수 있다.
- exactly-once라는 말에 기대면 위험하다. downstream 멱등성이 필요하다.
- partition key가 잘못되면 hot partition이 된다.

학습 포인트:

- producer ack, retry, linger, batch size 설정을 바꿔 본다.
- consumer lag가 쌓일 때 API 지연시간과 분리되는지 확인한다.
- `ad_id` key와 `click_id` key의 분산 차이를 실험한다.

## ClickHouse

선택 이유:

- 클릭/노출 이벤트처럼 append 중심의 대량 로그 분석에 강하다.
- 시간대별 집계, 광고별 CTR, reason code 분석을 빠르게 수행한다.
- 컬럼 기반 압축과 scan 성능이 좋다.

해결하는 문제:

- PostgreSQL에서 대량 group by가 OLTP 부하를 망치는 문제
- 광고주 리포트 조회 지연
- 어뷰징 패턴 분석

주의할 점:

- row 단위 update와 transaction에는 맞지 않는다.
- 작은 insert를 너무 자주 보내면 part가 많아져 성능이 나빠진다.
- 최종 정산 기준으로 쓰면 안 된다.

학습 포인트:

- batch insert와 단건 insert 성능을 비교한다.
- partition key와 order by key를 바꾸며 쿼리 성능을 본다.
- materialized view로 실시간 집계를 만든다.

## Outbox Pattern

선택 이유:

- DB 트랜잭션 성공과 이벤트 발행 사이의 불일치를 줄인다.
- 과금 원장 저장 후 이벤트 발행 실패가 생겨도 재시도할 수 있다.

해결하는 문제:

- DB commit은 됐는데 Kafka publish가 실패한 상황
- Kafka publish는 됐는데 DB rollback된 상황
- 이벤트 유실과 중복을 통제하는 문제

주의할 점:

- outbox table이 커지면 청소와 파티셔닝이 필요하다.
- publisher가 중복 발행할 수 있으므로 consumer 멱등성이 필요하다.
- outbox 지연은 분석 지연으로 이어진다.

학습 포인트:

- 같은 트랜잭션에서 business row와 outbox row를 함께 저장한다.
- publisher는 상태 전이를 `PENDING -> PUBLISHED`로 관리한다.
- 실패 이벤트를 재시도하고 poison message를 분리한다.

## Testcontainers

선택 이유:

- 실제 PostgreSQL, Redis, Kafka, ClickHouse를 테스트에서 띄워 볼 수 있다.
- 인메모리 DB로는 lock, index, transaction 차이를 제대로 검증하기 어렵다.

해결하는 문제:

- 운영 DB와 테스트 DB 차이
- 부분 인덱스, lock wait, isolation level 검증
- 재현 가능한 통합 테스트 환경

주의할 점:

- 테스트가 느려질 수 있다.
- CI에서 Docker 리소스가 부족할 수 있다.
- 컨테이너 startup 최적화가 필요할 수 있다.

학습 포인트:

- 단위 테스트와 통합 테스트를 구분한다.
- 동시성 테스트는 실제 DB로 실행한다.
- 테스트 후 원장/잔액 reconciliation 쿼리를 항상 실행한다.

## 기술 선택 요약

| 기술 | 선택 이유 | 해결 문제 | 조심할 점 |
| --- | --- | --- | --- |
| Spring Boot | API와 트랜잭션 구조화 | 서버 개발 생산성 | 트랜잭션 경계 오해 |
| PostgreSQL | 강한 정합성 | 클릭 과금, 원장 | hot row, lock wait |
| Redis | 빠른 단기 상태 | rate limit, 카운터 | 영구 원장 아님 |
| Kafka | 비동기 이벤트 로그 | 대량 이벤트 버퍼링 | 중복, lag, partition |
| ClickHouse | 대량 분석 | CTR/리포트/패턴 분석 | 정산 기준 부적합 |
| Outbox | DB와 이벤트 연결 | publish 유실 방지 | 중복 발행 대비 |
| Testcontainers | 실제 의존성 테스트 | 동시성/DB 검증 | 테스트 시간 |

## 학습할 때 던질 질문

- 이 기술이 없으면 어느 구간이 먼저 병목이 되는가?
- 이 기술이 정합성을 강하게 만드는가, 아니면 처리량을 높이는가?
- 장애가 나면 fail-open인가 fail-closed인가?
- 데이터가 중복되면 어떻게 제거하는가?
- 재처리하면 같은 결과가 나오는가?
- p50은 괜찮은데 p99가 나빠지는 이유는 무엇인가?
- 이 컴포넌트의 source of truth는 무엇인가?
