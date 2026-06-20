# Kafka Streams State Store는 저장소인가?

Kafka Streams도 어느 정도 저장소처럼 동작한다. 다만 PostgreSQL, Redis, ClickHouse 같은 범용 저장소라기보다는 "스트림 처리 중간 상태와 파생 결과를 저장하는 로컬 상태 저장소"에 가깝다.

## 한 줄 정리

```text
Kafka Streams State Store는 저장소가 맞지만,
source of truth로 쓰는 DB가 아니라 stream processing용 materialized state다.
```

## Kafka Streams가 상태를 저장하는 이유

단순히 메시지를 하나씩 변환하는 작업에는 저장소가 필요 없다.

```text
click-events -> map/filter -> output-topic
```

하지만 다음 작업에는 이전 이벤트를 기억해야 한다.

- 광고별 최근 1분 클릭 수
- IP별 최근 30초 클릭 수
- 클릭 이벤트와 노출 이벤트 join
- 캠페인별 누적 spend
- 중복 이벤트 제거

이런 처리를 위해 Kafka Streams는 state store를 사용한다.

```mermaid
flowchart LR
    A["click-events topic"] --> S["Kafka Streams App"]
    S <--> R["Local State Store"]
    R --> C["Kafka Changelog Topic"]
    S --> B["aggregate topic"]
```

## State Store의 실제 정체

Kafka Streams state store는 보통 애플리케이션 인스턴스 로컬 디스크에 저장된다.

대표 구현:

- RocksDB 기반 key-value store
- in-memory store
- window store
- session store

그리고 이 state store는 Kafka changelog topic으로 백업된다.

```text
local state store
-> 빠른 로컬 읽기/쓰기

changelog topic
-> 장애 복구와 재배치를 위한 Kafka 백업 로그
```

앱 인스턴스가 죽으면 새 인스턴스가 changelog topic을 읽어서 state store를 복구한다.

## 그래서 저장소라고 볼 수 있는 부분

저장소처럼 볼 수 있는 이유:

- key-value 형태로 상태를 저장한다.
- window aggregate 결과를 저장한다.
- 애플리케이션 재시작 후에도 changelog로 복구할 수 있다.
- Interactive Queries를 사용하면 특정 key의 상태를 조회할 수 있다.

예를 들어 다음 값은 Kafka Streams state store에 저장할 수 있다.

```text
ad_id=1001, window=2026-06-14T03:10:00, click_count=931
ip=1.2.3.4, window=30s, click_count=17
campaign_id=77, minute_spend=43000
```

## 하지만 일반 DB와 다른 점

Kafka Streams state store는 범용 DB가 아니다.

| 기준 | Kafka Streams State Store | 일반 DB / ClickHouse |
| --- | --- | --- |
| 주 목적 | 스트림 처리 중간 상태 | 영속 데이터 저장/조회 |
| 저장 위치 | 앱 인스턴스 로컬 | 독립 저장소 클러스터 |
| 복구 방식 | Kafka changelog replay | 자체 replication/backup |
| 조회 방식 | key 기반 조회 중심 | SQL, index, scan, aggregate |
| 데이터 성격 | 파생 상태 | 원본 또는 분석 데이터 |
| 장기 보관 | 부적합 | 적합 |
| 운영 책임 | 앱 배포/rebalance와 강하게 결합 | 저장소 자체 운영 |

즉, Kafka Streams state store는 "내 앱이 계산을 계속하기 위해 필요한 상태"이지, "회사의 장기 데이터 저장소"가 아니다.

## Source of Truth로 쓰면 안 되는 이유

과금 시스템에서는 source of truth 구분이 매우 중요하다.

이 프로젝트 기준 source of truth:

- 과금 원장: PostgreSQL
- 원본 클릭/노출 이벤트: Kafka topic 또는 ClickHouse 적재 로그
- 분석 리포트: ClickHouse
- 실시간 파생 카운터: Kafka Streams state store

Kafka Streams state store를 과금 원장으로 쓰면 안 되는 이유:

- 애플리케이션 인스턴스와 lifecycle이 묶여 있다.
- rebalancing 시 state가 이동하고 restore 시간이 필요하다.
- key-value 조회 중심이라 감사/정산 쿼리에 약하다.
- 외부 DB 트랜잭션과 하나로 묶기 어렵다.
- 운영자가 SQL로 자유롭게 검증하기 어렵다.

## 이 프로젝트에서 적합한 사용 예

Kafka Streams state store에 적합한 값:

```text
최근 1분 광고별 클릭 수
최근 30초 IP별 클릭 수
최근 5분 User-Agent별 클릭 비율
광고별 최근 CTR
캠페인별 실시간 spend 추정치
어뷰징 판단용 feature counter
```

적합하지 않은 값:

```text
최종 광고 잔액
과금 원장
광고주 충전금
정산 기준 데이터
장기 클릭 로그 원본
감사 대상 원본 이벤트
```

## Redis와도 다르다

Redis와 Kafka Streams state store는 둘 다 빠른 key-value 상태를 다룰 수 있지만 위치가 다르다.

```text
Redis
-> 여러 서비스가 공유하는 외부 인메모리 저장소

Kafka Streams State Store
-> Kafka Streams 앱 내부의 로컬 상태 저장소
```

Redis는 광고 서버들이 함께 보는 공유 카운터에 좋고, Kafka Streams state store는 스트림 앱이 이벤트를 처리하며 유지하는 파생 상태에 좋다.

## ClickHouse와도 다르다

ClickHouse는 장기 로그와 분석 쿼리에 강하다.

Kafka Streams state store는 "지금 흘러가는 이벤트 처리"에 필요한 상태에 강하다.

```text
최근 30초 동안 이 IP가 클릭을 몇 번 했나?
-> Kafka Streams state store

지난 90일 동안 캠페인별 CTR은 얼마인가?
-> ClickHouse
```

## 결론

Kafka Streams도 저장소처럼 상태를 저장한다.

하지만 그 저장소는 다음 성격이다.

- 로컬이다.
- Kafka changelog로 복구된다.
- key-value/window 상태에 적합하다.
- stream processing의 파생 상태다.
- 원장, 정산, 장기 로그의 source of truth는 아니다.

따라서 이 프로젝트에서는 Kafka Streams state store를 "실시간 판단용 뇌"처럼 쓰고, PostgreSQL과 ClickHouse를 "정합성과 분석을 위한 기록 저장소"로 두는 것이 좋다.
