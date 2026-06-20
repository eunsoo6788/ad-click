# 빅테크급 대용량 트래픽 설계

이 문서는 학습용 MVP를 넘어 초대형 트래픽에서 클릭 과금 서버가 어떤 형태로 확장되는지 설명한다. 숫자는 특정 회사의 실제 수치가 아니라, 설계를 검증하기 위한 가정이다.

## 트래픽 특성

배너 광고 시스템은 보통 노출 요청이 클릭보다 압도적으로 많다.

예시 가정:

- 노출 요청: 피크 수십만-수백만 RPS
- 클릭 요청: CTR에 따라 수천-수만 RPS 이상
- 관리자 API: 상대적으로 낮은 QPS
- 분석 쿼리: 요청 수는 적지만 읽는 데이터가 큼

중요한 차이:

- 노출은 매우 많고 빠르게 응답해야 한다.
- 클릭은 상대적으로 적지만 돈이 걸려 있어 정확해야 한다.
- 분석은 실시간성이 조금 늦어도 되지만 대량 스캔이 빨라야 한다.

## 병목 지도

| 구간 | 작은 규모 구현 | 대규모에서 터지는 이유 | 확장 방법 |
| --- | --- | --- | --- |
| 광고 후보 조회 | 매 요청 DB select | DB read QPS 한계 | 인메모리 snapshot, CDN/edge config |
| 노출 기록 | 매 요청 DB insert | write amplification | Kafka 비동기 로그 |
| 노출 균등화 | DB count/group by | 집계 쿼리 폭발 | Redis/local counters |
| 클릭 중복 방지 | DB unique insert | DB까지 중복 요청 도달 | Redis short cache + DB unique |
| 클릭 과금 | 광고 row update | 인기 광고 hot row | wallet shard, reservation |
| 분석 리포트 | PostgreSQL group by | OLTP와 분석 부하 충돌 | ClickHouse |
| 어뷰징 | 단순 DB 조회 | 고카디널리티 카운터 폭증 | Redis + stream processing |

## 읽기 경로 최적화

노출 API는 DB를 직접 바라보면 안 된다. 모든 요청이 `select active ads`를 수행하면 광고 수와 트래픽이 늘 때 DB가 먼저 병목이 된다.

권장 구조:

1. 관리자 API가 광고를 생성/수정한다.
2. 광고 변경 이벤트가 Kafka 또는 CDC로 발행된다.
3. serving node가 광고 카탈로그 snapshot을 메모리에 유지한다.
4. 노출 요청은 메모리에서 후보를 고른다.
5. 예산 소진 상태는 빠른 budget cache로 반영한다.

이 방식으로 해결하는 문제:

- DB read QPS 제거
- 네트워크 왕복 감소
- p99 지연시간 안정화
- DB 장애 시에도 짧은 시간 동안 serving 가능

주의할 점:

- snapshot이 stale할 수 있다.
- 예산 소진 광고가 잠깐 더 노출될 수 있다.
- 클릭 시점의 과금 검사가 최종 방어선이어야 한다.

## 쓰기 경로 최적화

노출 로그는 모든 요청마다 발생하므로 OLTP DB에 동기 insert하면 쓰기 병목이 된다.

권장 구조:

- 노출 이벤트는 Kafka topic으로 전송한다.
- producer는 짧은 timeout과 batch 설정을 사용한다.
- consumer가 ClickHouse에 batch insert한다.
- 원본 이벤트는 일정 기간 object storage에도 보관할 수 있다.

노출 이벤트는 과금의 직접 근거가 아니라 분석/감사/어뷰징 근거다. 클릭 과금은 signed token과 DB 트랜잭션으로 검증한다.

## 클릭 과금 확장

클릭 과금은 단순히 "큐에 넣고 나중에 차감"하면 안 된다. 사용자가 클릭한 뒤 광고주에게 과금되는 시스템이므로 중복 과금, 잔액 초과 과금, 환불 보정이 명확해야 한다.

### 1단계: 단일 row 조건부 update

가장 이해하기 쉬운 방식이다.

```sql
update ads
set balance_amount = balance_amount - cost_per_click
where id = :ad_id
  and balance_amount >= cost_per_click;
```

해결하는 문제:

- 음수 잔액 방지
- 동시 클릭에서 DB row lock으로 정합성 보장

새로 생기는 문제:

- 인기 광고 하나에 클릭이 몰리면 해당 row가 hot spot이 된다.
- lock wait가 늘고 p99가 나빠진다.

### 2단계: wallet shard

광고 하나의 예산을 여러 bucket으로 나눈다.

예시:

- `ad_wallet_buckets(ad_id, bucket_id, balance_amount)`
- 클릭 요청은 hash로 bucket을 선택한다.
- 각 bucket은 독립적으로 차감된다.

해결하는 문제:

- 단일 row lock 병목 완화
- 인기 광고 클릭을 여러 row로 분산

주의할 점:

- 전체 잔액 계산이 복잡해진다.
- 일부 bucket은 소진되고 다른 bucket은 남는 불균형이 생긴다.
- 최종 예산 소진 판정은 bucket 합계를 봐야 한다.

### 3단계: budget reservation

serving 또는 billing 노드가 작은 예산 덩어리를 미리 예약한다.

예시:

1. 광고 A의 중앙 wallet에서 10,000원을 reservation으로 가져온다.
2. 특정 billing shard가 그 reservation 안에서 클릭을 빠르게 차감한다.
3. reservation이 부족해지면 다시 중앙 wallet에서 가져온다.
4. 광고 종료 시 미사용 reservation을 반환한다.

해결하는 문제:

- 중앙 wallet write 빈도 감소
- 고트래픽 광고의 lock 경쟁 감소

주의할 점:

- reservation 회수와 만료 처리가 필요하다.
- 서버 장애 시 미사용 예산이 묶일 수 있다.
- 정확한 원장 reconciliation이 더 중요해진다.

## 노출 균등화 확장

전체 시스템에서 완벽하게 균등한 노출은 비싸다. 모든 노출 요청이 글로벌 카운터를 강하게 일관되게 업데이트해야 하기 때문이다.

대규모에서는 "짧은 시간 창에서 충분히 균등"을 목표로 한다.

전략:

- 리전/슬롯별로 균등화 카운터를 나눈다.
- serving node는 로컬 카운터와 Redis 카운터를 함께 사용한다.
- 카운터 업데이트는 약한 일관성을 허용한다.
- 장기 편차는 stream processor가 보정 신호로 반영한다.

학습 포인트:

- 강한 일관성과 낮은 지연시간은 동시에 얻기 어렵다.
- 노출 균등성은 돈의 원장보다 약한 정합성으로 처리해도 된다.
- 대신 클릭 과금은 강한 정합성이 필요하다.

## Kafka 파티셔닝

Kafka는 partition key가 중요하다.

노출 topic:

- key 후보: `slot_id`, `ad_id`, `publisher_id`
- 목적: 소비 부하 분산과 순서 요구사항의 균형

클릭 topic:

- key 후보: `ad_id` 또는 `click_id`
- 목적: 광고별 분석 순서가 필요하면 `ad_id`, 최대 분산이 필요하면 `click_id`

주의:

- `ad_id`를 key로 쓰면 인기 광고가 hot partition을 만들 수 있다.
- `click_id`를 key로 쓰면 분산은 좋지만 광고별 순서 보장은 약해진다.
- 분석에는 완전한 순서보다 멱등성과 재처리가 더 중요할 때가 많다.

## ClickHouse 적재

ClickHouse는 row 하나씩 insert하면 성능이 나쁘다. batch insert가 중요하다.

권장:

- batch size와 flush interval을 설정한다.
- 이벤트 시간 기준 partition을 둔다.
- 너무 작은 part가 많이 생기지 않게 한다.
- 중복 이벤트를 고려해 idempotent한 집계 전략을 둔다.

흔한 문제:

- consumer가 이벤트를 너무 작게 쪼개 insert한다.
- partition key가 잘못되어 merge 비용이 커진다.
- 고카디널리티 문자열을 무분별하게 넣어 압축 효율이 떨어진다.

## 장애 격리

대용량 시스템에서 가장 중요한 설계는 장애가 옆 경로로 번지지 않게 하는 것이다.

원칙:

- ClickHouse 장애가 클릭 과금을 막으면 안 된다.
- Kafka lag가 조금 늘어도 노출 API가 즉시 실패할 필요는 없다.
- Redis 장애 시 어뷰징 방어는 보수적으로 전환한다.
- DB connection pool이 포화되면 클릭 API는 빠르게 실패하거나 제한해야 한다.
- 관리자 API 장애가 공개 API에 영향을 주면 안 된다.

## Multi-region 관점

노출 serving은 리전별 active-active가 쉽다. 광고 카탈로그 snapshot과 로컬 카운터를 각 리전에 배포하면 된다.

클릭 과금은 더 어렵다. 같은 광고 예산을 여러 리전에서 동시에 차감하면 이중 과금과 초과 지출 위험이 생긴다.

선택지:

- 단일 writer 리전: 정합성은 단순하지만 리전 간 지연시간이 늘 수 있다.
- 광고 ID shard별 writer 리전: 광고마다 책임 리전을 둔다.
- 리전별 reservation: 각 리전에 예산을 미리 나눠 준다.

학습 순서는 단일 writer에서 시작하고, 이후 reservation 방식으로 확장하는 것을 권장한다.

## 최종 설계 원칙

- 노출은 빠르고 약한 정합성으로 처리한다.
- 클릭 과금은 느려도 강한 정합성으로 처리한다.
- 분석은 비동기와 재처리를 기본으로 한다.
- 어뷰징은 동기 방어선과 비동기 정밀 분석을 나눈다.
- 모든 비동기 경로는 중복 이벤트를 전제로 설계한다.
- 돈의 기준은 항상 원장과 reconciliation이다.
