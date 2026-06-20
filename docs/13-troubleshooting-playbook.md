# 트러블슈팅 플레이북

이 문서는 대용량 클릭 과금 서버에서 자주 생기는 장애와 분석 방법을 정리한다. 학습할 때는 일부러 장애를 만들어 보고, 관찰 지표와 복구 절차를 따라가면 좋다.

## 공통 접근 순서

1. 영향 범위를 확인한다.
2. 공개 API, 과금, 분석 중 어느 경로가 문제인지 나눈다.
3. 최근 배포, 설정 변경, 트래픽 급증, 외부 의존성 장애를 확인한다.
4. p50보다 p95/p99와 error rate를 먼저 본다.
5. source of truth를 기준으로 데이터 정합성을 확인한다.
6. 임시 완화 후 원인 제거와 재발 방지를 나눈다.

## 클릭 중복 과금

증상:

- 같은 사용자가 한 번 클릭했는데 광고 잔액이 여러 번 차감된다.
- `billing_ledger`에 같은 `click_id`의 `CLICK_DEBIT`가 여러 건 보인다.

가능한 원인:

- `click_id` 유니크 제약이 없다.
- tracking token이 클릭마다 새로 생성되어 같은 클릭 재시도를 구분하지 못한다.
- Kafka consumer가 재처리하면서 멱등성 없이 원장을 또 썼다.
- DB 트랜잭션 밖에서 클릭 insert와 잔액 차감을 따로 처리했다.

확인:

```sql
select click_id, count(*)
from billing_ledger
where type = 'CLICK_DEBIT'
group by click_id
having count(*) > 1;
```

대응:

- `billing_ledger(click_id) where type = 'CLICK_DEBIT'` 유니크 인덱스를 추가한다.
- 클릭 insert, 잔액 차감, 원장 insert를 같은 트랜잭션에 넣는다.
- 재처리 consumer는 event id 또는 click id 기준으로 멱등 처리한다.
- 이미 중복 과금된 건은 `REFUND` 원장을 추가한다.

재발 방지:

- 멱등성 동시성 테스트를 CI에 넣는다.
- 원장 중복 점검 쿼리를 알람으로 등록한다.

## 광고 잔액이 음수가 됨

증상:

- `ads.balance_amount < 0`
- 광고가 예산보다 더 많이 과금됨

가능한 원인:

- 애플리케이션에서 `select balance` 후 `update balance`를 분리했다.
- 조건부 update가 없다.
- 여러 wallet bucket 합산 로직이 잘못됐다.
- 환불/조정 원장이 balance에 잘못 반영됐다.

확인:

```sql
select id, balance_amount, cost_per_click, status
from ads
where balance_amount < 0;
```

대응:

- 즉시 해당 광고를 `PAUSED_BUDGET_EXHAUSTED`로 전환한다.
- 원장과 balance를 대조한다.
- 초과 과금은 refund 원장으로 보정한다.
- 차감 SQL을 `balance_amount >= cost_per_click` 조건부 update로 바꾼다.

재발 방지:

- DB check constraint를 둔다.
- 동시 클릭 테스트를 추가한다.
- 과금 서비스에 lock wait와 affected row metric을 추가한다.

## 클릭 API p99 급증

증상:

- 평균 지연시간은 괜찮지만 p99가 크게 증가한다.
- 특정 광고 클릭에서만 느리다.
- DB lock wait가 증가한다.

가능한 원인:

- 인기 광고의 wallet row hot spot
- connection pool 고갈
- 긴 트랜잭션
- 원장 테이블 인덱스 부족
- 외부 API 호출이 트랜잭션 안에 있음

확인:

- DB lock wait time
- slow query log
- connection pool active/pending
- 광고 ID별 클릭 latency
- transaction duration

대응:

- 트랜잭션 안의 작업을 최소화한다.
- 클릭 과금 SQL 인덱스를 확인한다.
- 인기 광고에 wallet bucket을 적용한다.
- connection pool을 무작정 늘리지 말고 DB CPU/IO와 함께 본다.

재발 방지:

- 광고 ID별 p99 latency metric을 만든다.
- hot ad 부하 테스트를 정기 실행한다.
- transaction timeout을 설정한다.

## 노출 API 처리량 부족

증상:

- 노출 API CPU와 DB read가 동시에 증가한다.
- 광고 후보 조회 쿼리가 상위 slow query에 나타난다.
- 광고 수가 늘수록 응답 시간이 증가한다.

가능한 원인:

- 매 요청마다 DB에서 활성 광고를 조회한다.
- 노출 로그를 OLTP DB에 동기 insert한다.
- 균등화를 위해 DB group by count를 수행한다.
- 소재 URL 또는 광고주 정보를 매번 join한다.

대응:

- 광고 카탈로그 snapshot을 메모리에 올린다.
- 노출 이벤트는 Kafka로 비동기 전송한다.
- 균등화 카운터는 Redis 또는 로컬 카운터를 사용한다.
- 소재 메타데이터를 denormalized snapshot으로 만든다.

재발 방지:

- 노출 API에서 DB query count를 0에 가깝게 유지한다.
- 배포 전 후보 광고 수를 늘린 부하 테스트를 실행한다.

## Kafka lag 증가

증상:

- 노출/클릭 분석 지표가 늦게 반영된다.
- consumer lag가 계속 증가한다.
- ClickHouse 적재 worker CPU 또는 insert latency가 높다.

가능한 원인:

- consumer 처리량 부족
- ClickHouse batch size가 너무 작음
- 특정 partition hot spot
- poison message로 consumer가 반복 실패
- downstream 장애

확인:

- topic별 lag
- partition별 lag
- consumer error log
- ClickHouse insert latency
- batch size와 flush interval

대응:

- consumer instance를 늘린다. 단 partition 수보다 많이 늘려도 효과가 제한된다.
- batch insert 크기를 키운다.
- poison message를 dead-letter topic으로 보낸다.
- partition key를 재검토한다.

재발 방지:

- lag 알람을 설정한다.
- consumer 처리량 목표를 부하 테스트로 검증한다.
- 이벤트 schema validation을 producer 쪽에 추가한다.

## ClickHouse insert가 느림

증상:

- insert latency 증가
- merge backlog 증가
- 작은 part가 과도하게 많음
- 분석 쿼리 지연

가능한 원인:

- 단건 또는 작은 batch insert
- partition이 너무 잘게 나뉨
- order by key가 쿼리 패턴과 맞지 않음
- 고카디널리티 문자열 컬럼 과다

대응:

- batch insert로 바꾼다.
- flush interval과 batch size를 조정한다.
- 날짜 단위 partition을 우선 검토한다.
- 문자열 dimension은 LowCardinality 적용을 검토한다.

재발 방지:

- insert batch size metric을 본다.
- part count와 merge backlog 알람을 만든다.

## Redis hot key

증상:

- 특정 key command latency가 높다.
- Redis CPU가 높다.
- 노출 균등화나 rate limit이 특정 광고/슬롯에서 느리다.

가능한 원인:

- 모든 노출이 하나의 sorted set을 업데이트한다.
- 인기 광고 rate limit key에 요청이 몰린다.
- Lua script가 너무 많은 member를 순회한다.

대응:

- key를 slot, region, time bucket으로 나눈다.
- local counter와 주기적 flush를 섞는다.
- sorted set 크기를 제한한다.
- Lua script 시간 복잡도를 줄인다.

재발 방지:

- key cardinality와 command latency를 모니터링한다.
- hot key 탐지 도구를 운영한다.

## 예산 소진 광고가 계속 노출됨

증상:

- balance가 부족한 광고가 노출 API 응답에 포함된다.
- 클릭 시에는 `BUDGET_EXHAUSTED`로 거절된다.

가능한 원인:

- serving snapshot이 stale하다.
- budget cache 갱신 이벤트가 지연됐다.
- Kafka lag로 상태 변경 이벤트가 늦게 반영됐다.
- 리전별 cache invalidation이 실패했다.

대응:

- 클릭 과금에서는 계속 최종 DB 잔액을 검사한다.
- 광고 소진 이벤트를 우선순위 높은 channel로 전파한다.
- cache TTL을 줄인다.
- 예산 부족 광고를 Redis denylist에 즉시 넣는다.

재발 방지:

- 예산 소진 후 노출 발생 수를 metric으로 만든다.
- snapshot version과 갱신 지연시간을 모니터링한다.

## 어뷰징 차단 오탐 증가

증상:

- 정상 사용자 클릭이 `REJECTED_ABUSE`로 많이 거절된다.
- 특정 회사/학교/카페 네트워크에서 클릭이 막힌다.

가능한 원인:

- IP 단위 rate limit이 너무 강함
- NAT 환경을 고려하지 않음
- viewer cookie가 자주 초기화됨
- 너무 빠른 클릭 기준이 실제 사용자 행동과 맞지 않음

대응:

- IP 단독 기준보다 viewer+ad, exposure_id, user agent 등 복합 신호를 사용한다.
- 보류 상태를 활용해 즉시 거절을 줄인다.
- reason code별 거절률을 분석한다.
- 임계값을 점진적으로 조정한다.

재발 방지:

- 어뷰징 룰 변경은 feature flag로 배포한다.
- rule별 precision/recall을 운영 데이터로 검토한다.

## 장애 연습 체크리스트

정기적으로 아래를 실험한다.

- 같은 click_id 1,000회 동시 요청
- 잔액 10회분 광고에 클릭 100회 동시 요청
- Redis 중단 후 클릭 API 동작
- Kafka consumer 중단 후 lag 회복
- ClickHouse 중단 후 과금 정상 여부
- PostgreSQL lock wait 강제 발생
- 광고 소진 이벤트 전파 지연
- outbox publisher 중단과 재시작

## 복구의 기준

복구 완료는 서버가 다시 응답하는 것만으로 판단하지 않는다.

반드시 확인할 것:

- 광고 잔액과 원장 합계가 일치한다.
- 중복 과금이 없다.
- 예산 소진 광고가 노출 후보에서 빠졌다.
- Kafka lag가 정상 범위로 돌아왔다.
- ClickHouse 지표가 지연분을 따라잡았다.
- 어뷰징 reason code가 비정상적으로 튀지 않는다.
