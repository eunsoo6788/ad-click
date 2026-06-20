# Kafka Consumer와 Kafka Streams 차이

Kafka를 쓴다고 해서 모두 같은 방식으로 메시지를 처리하는 것은 아니다. 일반적인 Kafka producer/consumer API는 "메시지 송수신 라이브러리"에 가깝고, Kafka Streams는 Kafka 위에서 동작하는 "스트림 처리 프레임워크"에 가깝다.

## 한 줄 비교

```text
Kafka Consumer:
메시지를 읽어서 내가 직접 비즈니스 로직을 수행한다.

Kafka Streams:
Kafka topic을 입력 테이블/스트림처럼 보고, 필터/변환/집계/join/window 처리를 선언적으로 구성한다.
```

## 일반 Kafka Producer/Consumer

일반 Kafka API는 가장 기본적인 방식이다.

```mermaid
flowchart LR
    A["Producer"] --> K["Kafka Topic"]
    K --> C["Consumer"]
    C --> DB["Database"]
```

Consumer가 직접 책임지는 것:

- 메시지 poll
- 역직렬화
- 비즈니스 로직 실행
- DB 트랜잭션
- 멱등성 처리
- offset commit
- 실패 재시도
- DLQ 전송
- 외부 API 호출

클릭 과금 worker처럼 돈이 걸린 처리는 일반 consumer가 더 명확하다.

```text
CLICK_BILLING_REQUESTED consume
-> idempotency check
-> budget debit transaction
-> billing_ledger insert
-> result event publish
-> offset commit
```

장점:

- 동작이 명확하다.
- DB 트랜잭션과 외부 API 호출을 세밀하게 제어하기 좋다.
- 실패 처리, 재시도, DLQ 정책을 도메인에 맞게 설계하기 쉽다.
- Spring Kafka와 잘 맞는다.

단점:

- 집계, window, join, state store를 직접 구현해야 한다.
- 여러 topic을 조합하는 처리가 복잡해질 수 있다.
- 상태ful 스트림 처리 코드를 직접 관리해야 한다.

## Kafka Streams

Kafka Streams는 Kafka topic을 계속 흘러오는 데이터 흐름으로 보고, 그 위에서 변환과 집계를 구성한다.

```mermaid
flowchart LR
    A["Input Topic"] --> S["Kafka Streams App"]
    S --> B["Output Topic"]
    S <--> R["Local State Store"]
    R --> C["Kafka Changelog Topic"]
```

Kafka Streams가 제공하는 것:

- stream/table 추상화
- map/filter/groupBy/count/reduce/aggregate
- windowed aggregation
- stream-stream join
- stream-table join
- local state store
- state store 복구용 changelog topic
- repartition topic
- exactly-once processing 옵션

예를 들어 최근 1분 광고별 클릭 수를 계속 계산하는 코드는 Kafka Streams에 잘 맞는다.

```text
click-events
-> group by ad_id
-> window 1 minute
-> count
-> ad-click-counts topic
```

장점:

- 실시간 집계와 window 처리가 편하다.
- 상태 저장 집계를 프레임워크가 관리한다.
- Kafka topic 간 변환 파이프라인을 만들기 좋다.
- 로컬 state store와 changelog로 장애 복구가 가능하다.

단점:

- 내부 topic, state store, repartition을 이해해야 한다.
- 외부 DB 트랜잭션과 하나로 묶기 어렵다.
- 과금처럼 부작용이 큰 비즈니스 로직에는 설계 난이도가 올라간다.
- 운영 시 state store 디스크, rebalance, restore 시간이 중요해진다.

## 이 프로젝트에서의 선택

비동기 과금 경로는 일반 Kafka consumer가 우선이다.

```mermaid
flowchart LR
    A["CLICK_BILLING_REQUESTED"] --> W["Billing Worker Consumer"]
    W --> DB["PostgreSQL Ledger"]
    W --> B["CLICK_BILLED / REJECTED"]
```

이유:

- 과금은 DB 트랜잭션이 핵심이다.
- 중복 메시지에 대해 멱등 처리가 필요하다.
- `offset commit`을 DB commit 이후에 해야 한다.
- 실패 시 재시도와 DLQ 정책을 명확히 가져가야 한다.
- 돈을 차감하는 로직은 선언형 집계보다 명시적인 제어가 안전하다.

반면 분석성 집계는 Kafka Streams 후보가 될 수 있다.

```mermaid
flowchart LR
    A["CLICK_BILLED"] --> S["Kafka Streams"]
    S --> B["ad-click-counts"]
    S --> C["campaign-spend-per-minute"]
    S --> D["abuse-signal-events"]
```

적합한 작업:

- 광고별 1분 클릭 수
- 슬롯별 노출 수
- IP/User-Agent별 이상 클릭 비율
- 캠페인별 분 단위 비용 집계
- 클릭 이벤트와 노출 이벤트 join
- 실시간 어뷰징 signal 생성

## Consumer와 Streams의 차이를 처리 성격으로 보기

| 기준 | Kafka Consumer | Kafka Streams |
| --- | --- | --- |
| 주요 목적 | 메시지를 읽어 비즈니스 로직 수행 | topic 간 실시간 변환/집계 |
| 코드 스타일 | 명령형 | 선언형 파이프라인 |
| 상태 관리 | 직접 구현 | state store 제공 |
| DB 트랜잭션 | 제어하기 쉬움 | 외부 DB와 묶기 어려움 |
| window 집계 | 직접 구현 필요 | 기본 제공 |
| join | 직접 구현 필요 | stream/table join 제공 |
| 운영 포인트 | offset, retry, DLQ, idempotency | state store, changelog, repartition, restore |
| 이 프로젝트 추천 용도 | 과금 worker | 실시간 집계/어뷰징 signal |

## 과금에는 왜 Streams를 조심해야 하나?

Kafka Streams도 exactly-once processing을 지원할 수 있다. 하지만 여기서의 exactly-once는 주로 Kafka 내부 처리 관점이다.

과금 worker는 PostgreSQL에 다음 작업을 해야 한다.

- `processed_kafka_messages` insert
- 광고 예산 차감
- `billing_ledger` insert
- `ad_clicks` 상태 변경
- 결과 outbox event 저장

이 작업은 DB 트랜잭션으로 묶어야 한다. Kafka Streams의 state store 트랜잭션과 PostgreSQL 트랜잭션을 하나의 원자적 트랜잭션으로 묶는 것은 현실적으로 어렵다.

그래서 과금은 일반 consumer로 명시적으로 처리하는 편이 학습과 운영 모두에 좋다.

## 추천 학습 순서

1. 일반 Kafka consumer로 `CLICK_BILLING_REQUESTED`를 처리한다.
2. DB 트랜잭션, 멱등성 테이블, offset commit 순서를 익힌다.
3. 과금 결과 이벤트를 다시 Kafka로 발행한다.
4. `CLICK_BILLED` topic을 기반으로 간단한 read model consumer를 만든다.
5. 그 다음 Kafka Streams로 분 단위 집계나 어뷰징 signal을 만든다.

이 순서가 좋은 이유는, 먼저 Kafka를 "신뢰 가능한 비동기 작업 큐"처럼 다루는 감각을 익히고 나서 Kafka Streams의 상태ful 처리로 확장할 수 있기 때문이다.
