# 비동기 과금 학습 로드맵

최종 목표는 Kafka 기반 비동기 클릭 과금과 Budget Reservation이다. 하지만 이 목표로 바로 가면 멱등성, 원장, 예산 소진, 재처리, reconciliation이 한꺼번에 섞여 학습 난도가 급격히 올라간다.

따라서 아래 순서로 진행한다.

```mermaid
flowchart TD
    A["1. 동기 과금 모델"] --> B["2. 원장/잔액 검증"]
    B --> C["3. 이벤트 발행과 Outbox"]
    C --> D["4. Kafka 분석 파이프라인"]
    D --> E["5. 비동기 Shadow Billing"]
    E --> F["6. Budget Reservation"]
    F --> G["7. 비동기 과금 전환"]
    G --> H["8. 장애 주입과 Reconciliation"]
```

## 1단계: 동기 과금 모델

목표:

- 클릭 1건이 정확히 1번만 과금되는 모델을 만든다.
- 잔액이 부족하면 과금되지 않아야 한다.
- 중복 클릭이 들어와도 원장이 1건만 생겨야 한다.

왜 먼저 하는가:

- 비동기 과금도 결국 같은 정합성 규칙을 지켜야 한다.
- 동기 모델은 문제를 가장 작게 쪼갠 형태다.
- 이 단계가 틀리면 Kafka를 붙여도 문제만 더 빠르게 퍼진다.

구현 대상:

- `ads`
- `ad_clicks`
- `billing_ledger`
- 클릭 과금 service
- `click_id` 유니크 제약
- 조건부 잔액 차감

넘어가는 기준:

- 같은 `click_id` 100번 재시도 시 과금 1건
- 잔액 10회분 광고에 클릭 100건 동시 요청 시 과금 10건
- 광고 잔액이 음수가 되지 않음
- 원장 합계와 광고 잔액이 일치

## 2단계: 원장/잔액 검증 자동화

목표:

- 정합성 깨짐을 테스트와 쿼리로 바로 잡아낸다.
- 돈의 source of truth를 원장으로 이해한다.

왜 필요한가:

- 비동기 과금에서는 처리 시점이 밀리고 재처리가 발생한다.
- 사람이 눈으로 확인하는 방식은 대용량에서 통하지 않는다.
- reconciliation은 비동기 과금의 안전벨트다.

구현 대상:

- 광고별 원장 합계 검증 쿼리
- 테스트 종료 후 invariant 검증
- 중복 원장 탐지
- 음수 잔액 탐지

넘어가는 기준:

- 모든 통합 테스트가 reconciliation 쿼리를 통과
- 일부러 중복 원장을 넣으면 검증이 실패
- 일부러 balance를 틀리게 만들면 검증이 실패

## 3단계: 이벤트 발행과 Outbox

목표:

- 클릭 과금 트랜잭션 성공 후 이벤트를 안정적으로 발행한다.
- DB commit과 Kafka publish 사이 불일치를 줄인다.

왜 바로 Kafka producer를 호출하지 않는가:

- DB commit 후 Kafka publish 실패가 생길 수 있다.
- Kafka publish 성공 후 DB rollback이 생길 수 있다.
- Outbox는 이 둘 사이의 애매한 구간을 줄여준다.

구현 대상:

- `outbox_events`
- 과금 트랜잭션 안에서 outbox row 저장
- outbox publisher
- publish retry
- `PENDING`, `PUBLISHED`, `FAILED` 상태

넘어가는 기준:

- 과금 성공 시 outbox event가 반드시 생김
- publisher 실패 후 재시도 가능
- 같은 outbox event가 중복 발행되어도 consumer가 멱등 처리 가능

## 4단계: Kafka 분석 파이프라인

목표:

- 과금 결과 이벤트를 Kafka로 흘리고, 분석/집계를 비동기로 처리한다.
- 사용자 요청 경로와 분석 경로를 분리한다.

왜 필요한가:

- 노출/클릭 집계는 요청 경로에서 처리하면 병목이 된다.
- Kafka lag가 생겨도 과금 정합성은 유지되어야 한다.
- 비동기 처리의 기본 감각을 안전한 분석 경로에서 먼저 익힌다.

구현 대상:

- `click-billed-events` topic
- `exposure-events` topic
- Kafka producer
- Kafka consumer
- ClickHouse 또는 임시 read model 적재

넘어가는 기준:

- Kafka consumer를 꺼도 클릭 과금은 정상 동작
- consumer 재시작 후 lag를 따라잡음
- 중복 이벤트가 들어와도 집계가 터지지 않음

## 5단계: 비동기 Shadow Billing

목표:

- Kafka click event를 consumer가 읽어 "과금했을 것"을 계산하되, 실제 돈은 차감하지 않는다.
- 동기 과금 결과와 shadow 결과를 비교한다.

왜 shadow mode가 필요한가:

- 비동기 과금으로 바로 전환하면 돈이 틀렸을 때 피해가 크다.
- shadow mode는 실제 과금 없이 알고리즘을 검증할 수 있다.
- Kafka retry, out-of-order, consumer crash를 안전하게 실험할 수 있다.

구현 대상:

- `click-requested-events` topic
- shadow billing consumer
- shadow result table
- 동기 원장과 shadow 결과 비교 배치

넘어가는 기준:

- 같은 입력에 대해 동기 과금 결과와 shadow 결과가 일치
- consumer crash 후 재처리해도 shadow 결과가 중복되지 않음
- 예산 소진 시점이 동기 결과와 크게 어긋나지 않음

## 6단계: Budget Reservation

목표:

- 중앙 예산을 shard별 reservation으로 나눈다.
- shard는 자신이 예약받은 한도 안에서만 클릭을 차감한다.

왜 필요한가:

- 비동기 consumer가 매 클릭마다 중앙 wallet row를 update하면 hot row 병목이 생긴다.
- reservation은 처리량을 높이면서 초과 과금을 제한한다.
- Kafka가 순간 피크를 흡수하는 동안 각 shard의 지출 한도를 유지할 수 있다.

구현 대상:

- `central_ad_wallet`
- `budget_reservations`
- reservation 발급 API 또는 내부 service
- reservation 차감 로직
- reservation 만료/회수
- reservation reconciliation

넘어가는 기준:

- 여러 shard가 동시에 reservation을 요청해도 중앙 available이 음수가 되지 않음
- shard가 reservation 한도 밖으로 차감하지 못함
- shard 장애 후 미사용 reservation이 회수됨
- 중앙 wallet, reservation, 원장 합계가 일치

## 7단계: 비동기 과금 전환

목표:

- 일부 광고에 대해 클릭 과금을 Kafka consumer가 실제로 처리한다.
- 클릭 API는 event produce 후 빠르게 redirect한다.

왜 일부 광고부터 시작하는가:

- 비동기 과금은 장애 반경이 크다.
- feature flag로 작은 범위에서 검증해야 한다.
- 동기 과금 경로를 fallback으로 남겨두면 복구가 쉽다.

구현 대상:

- 광고별 billing mode: `SYNC`, `ASYNC_SHADOW`, `ASYNC_ACTIVE`
- 클릭 상태: `PENDING`, `BILLED`, `REJECTED_BUDGET_EXHAUSTED`, `DUPLICATE`
- async click dedupe
- async billing consumer
- fallback 정책

넘어가는 기준:

- `ASYNC_ACTIVE` 광고에서 중복 과금 없음
- Kafka lag가 있어도 최종 원장 정합성 유지
- 예산 소진 후 추가 클릭은 rejected 처리
- feature flag를 꺼서 동기 과금으로 되돌릴 수 있음

## 8단계: 장애 주입과 Reconciliation

목표:

- 장애가 나도 돈이 틀어지지 않는지 검증한다.
- 틀어진 경우 탐지와 보정이 가능한지 확인한다.

장애 시나리오:

- Kafka producer retry
- consumer crash after debit before offset commit
- consumer crash after ledger insert before dedupe update
- reservation 만료 직전 클릭 처리
- 중앙 wallet DB 지연
- ClickHouse 장애
- Redis 장애
- 같은 click event 중복 1,000건

넘어가는 기준:

- 모든 장애 후 중복 원장이 없다.
- 잔액이 음수가 되지 않는다.
- reconciliation이 차이를 탐지한다.
- 보정 원장으로 복구할 수 있다.

## 최종 아키텍처 목표

```mermaid
flowchart LR
    ClickAPI["Click API"] --> Kafka["click-requested topic"]
    ClickAPI --> Redirect["Fast redirect"]

    Kafka --> ConsumerA["Billing shard A"]
    Kafka --> ConsumerB["Billing shard B"]
    Kafka --> ConsumerC["Billing shard C"]

    Central["Central Wallet"] -->|reserve| R1["Reservation A"]
    Central -->|reserve| R2["Reservation B"]
    Central -->|reserve| R3["Reservation C"]

    ConsumerA --> R1
    ConsumerB --> R2
    ConsumerC --> R3

    ConsumerA --> Ledger["Billing Ledger"]
    ConsumerB --> Ledger
    ConsumerC --> Ledger

    Ledger --> Outbox["Outbox"]
    Outbox --> Analytics["Kafka / ClickHouse"]
    Ledger --> Recon["Reconciliation Job"]
    R1 --> Recon
    R2 --> Recon
    R3 --> Recon
    Central --> Recon
```

## 내가 유도할 진행 방식

앞으로 구현은 아래 원칙으로 진행한다.

- 새 기술을 붙이기 전에 먼저 그 기술이 해결할 병목을 테스트로 재현한다.
- 돈이 움직이는 변경은 항상 원장과 reconciliation을 먼저 설계한다.
- Kafka consumer는 중복 이벤트를 정상 상황으로 보고 만든다.
- 한 번에 전체 비동기 전환을 하지 않고 `SYNC -> ASYNC_SHADOW -> ASYNC_ACTIVE`로 간다.
- 각 단계는 "통과 기준"을 만족해야 다음 단계로 넘어간다.

## 바로 다음 할 일

다음 구현 단계는 1단계다.

1. PostgreSQL 기반 스키마 마이그레이션을 만든다.
2. 광고 충전과 동기 클릭 과금 service를 만든다.
3. 중복 클릭/동시 클릭 테스트를 만든다.
4. 원장/잔액 reconciliation 테스트를 만든다.

이 단계는 비동기 과금이 아니지만, 비동기 과금의 정답지를 만드는 과정이다.
