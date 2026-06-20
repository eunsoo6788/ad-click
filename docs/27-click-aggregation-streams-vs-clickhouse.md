# 클릭 집계와 로그: Kafka Streams vs ClickHouse

클릭 집계와 로그 저장은 Kafka Streams와 ClickHouse 중 하나만 고르는 문제가 아니다. 두 기술은 처리하는 위치와 목적이 다르다.

```text
Kafka Streams = 흐르는 이벤트를 실시간으로 계산한다.
ClickHouse    = 쌓인 이벤트를 빠르게 조회하고 분석한다.
```

## 역할 차이

| 구분 | Kafka Streams | ClickHouse |
| --- | --- | --- |
| 주 목적 | 실시간 스트림 처리 | 대용량 로그 분석 |
| 처리 위치 | Kafka topic 사이 | 저장된 컬럼 데이터 |
| 강한 영역 | window 집계, join, 실시간 signal | SQL 분석, dashboard, 장기 보관 |
| 데이터 성격 | 흐르는 이벤트 | 적재된 이벤트 |
| 상태 저장 | local state store + changelog | 테이블, 파티션, 머지트리 |
| 조회 방식 | 결과 topic을 소비 | SQL query |
| 추천 용도 | 1분 클릭 수, 어뷰징 signal | 원본 로그, 리포트, reconciliation |

## ClickHouse가 좋은 경우

클릭 로그와 노출 로그를 장기적으로 쌓고 분석하려면 ClickHouse가 좋다.

적합한 작업:

- 광고별 클릭 수 조회
- 캠페인별 비용 집계
- 슬롯별 노출/클릭/CTR 리포트
- 시간대별 트렌드 분석
- 광고주 dashboard
- 운영자 dashboard
- 원본 이벤트 보관
- Redis 노출 카운터와 실제 로그 reconciliation
- 과금 ledger와 클릭 로그 비교

예시 쿼리:

```sql
SELECT
  ad_id,
  count(*) AS clicks,
  sum(cost_per_click) AS cost
FROM click_events
WHERE occurred_at >= now() - INTERVAL 1 DAY
GROUP BY ad_id
ORDER BY clicks DESC;
```

ClickHouse는 많은 로그를 컬럼 방식으로 압축 저장하고, 특정 컬럼 기준 집계를 빠르게 처리한다. 그래서 "나중에 사람이 조회하는 분석"에 강하다.

## Kafka Streams가 좋은 경우

이벤트가 들어오는 즉시 계산 결과가 필요하면 Kafka Streams가 좋다.

적합한 작업:

- 최근 1분 광고별 클릭 수 계산
- 최근 5분 IP별 클릭 수 계산
- 클릭 이벤트와 노출 이벤트 join
- 비정상 클릭 패턴 signal 생성
- 실시간 rate limit feed 생성
- 캠페인별 분 단위 spend stream 생성
- dashboard용 사전 집계 topic 생성

예시 흐름:

```mermaid
flowchart LR
    A["click-events"] --> S["Kafka Streams"]
    S --> B["ad-click-counts-1m"]
    S --> C["abuse-signal-events"]
    S --> D["campaign-spend-1m"]
```

Kafka Streams는 "지금 들어오는 이벤트를 보고 즉시 판단해야 하는 작업"에 강하다.

## 이 프로젝트의 권장 구조

클릭/노출 로그는 Kafka를 중심으로 흘리고, 목적에 따라 두 갈래로 나눈다.

```mermaid
flowchart LR
    A["Ad Server"] --> K["Kafka"]
    K --> CH["ClickHouse"]
    K --> KS["Kafka Streams"]
    KS --> S1["real-time aggregate topics"]
    KS --> S2["abuse signal topics"]
    CH --> D["Dashboard / Reports"]
```

추천:

- 원본 클릭/노출 로그: Kafka -> ClickHouse
- 장기 분석과 리포트: ClickHouse
- 실시간 집계와 이상 탐지 signal: Kafka Streams
- 돈과 원장: PostgreSQL

## 왜 ClickHouse만으로는 부족할 수 있나?

ClickHouse도 빠르지만, 보통 "저장된 데이터를 query"하는 시스템이다. 이벤트가 들어오는 즉시 다른 topic으로 결과를 흘려보내거나, 초 단위로 abuse signal을 만들어 다른 서비스가 바로 소비해야 한다면 Kafka Streams가 더 자연스럽다.

예를 들어 다음 요구사항은 Kafka Streams 쪽이 잘 맞는다.

```text
같은 IP에서 30초 안에 동일 광고를 20번 클릭하면 abuse-signal-events topic으로 발행한다.
```

이건 저장 후 사람이 query하는 분석이 아니라, 실시간으로 다른 시스템에 signal을 넘기는 문제다.

## 왜 Kafka Streams만으로는 부족한가?

Kafka Streams의 state store는 장기 로그 분석 DB가 아니다.

다음 요구사항은 ClickHouse 쪽이 잘 맞는다.

```text
지난 90일 동안 광고주별, 캠페인별, 슬롯별 CTR과 과금액을 조회한다.
```

Kafka Streams state store에 모든 분석 데이터를 장기 보관하고 임의 SQL 조회를 제공하는 것은 맞지 않다. 이런 작업은 ClickHouse가 담당하는 것이 자연스럽다.

## 최종 선택 기준

질문이 "지금 바로 판단해야 하는가?"라면 Kafka Streams를 본다.

질문이 "많이 쌓인 데이터를 빠르게 조회해야 하는가?"라면 ClickHouse를 본다.

```text
실시간 signal, window 집계, stream join
-> Kafka Streams

로그 저장, SQL 분석, dashboard, reconciliation
-> ClickHouse
```

## 학습 순서

이 프로젝트에서는 다음 순서를 추천한다.

1. Kafka consumer로 클릭/과금 결과 이벤트를 받는다.
2. ClickHouse 또는 테스트용 read model에 원본 로그를 적재한다.
3. SQL로 광고별 클릭 수, 비용, CTR을 조회한다.
4. 그 다음 Kafka Streams로 1분 window 집계를 만든다.
5. 마지막으로 Kafka Streams에서 abuse signal을 만들어 별도 topic으로 발행한다.

이 순서가 좋은 이유는 먼저 "로그를 쌓고 분석하는 감각"을 익힌 뒤, "흐르는 이벤트를 즉시 계산하는 감각"으로 확장할 수 있기 때문이다.
