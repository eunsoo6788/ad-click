# Redis 기반 광고 노출 균등화 설계

광고 노출 균등화는 "모든 요청에서 완벽히 같은 비율"을 보장하는 문제가 아니다. 빅테크급 트래픽에서는 여러 광고 서버가 동시에 요청을 처리하므로, 현실적인 목표는 다음과 같다.

- 같은 슬롯의 활성 광고 간 최근 노출 편차를 작게 유지한다.
- 광고 선택과 카운터 증가를 원자적으로 처리한다.
- Redis 장애나 카운터 유실이 과금 정합성을 깨지 않게 한다.
- 장기적으로는 DB/ClickHouse 집계와 Redis 카운터를 reconciliation 한다.

## 기본 아이디어

Redis sorted set을 슬롯별 노출 카운터로 사용한다.

```text
fair:{slot_id}:{yyyyMMddHHmm}:exposures
```

- 자료구조: sorted set
- member: `ad_id`
- score: 최근 윈도우의 노출 수
- 선택 기준: score가 가장 낮은 광고
- 동률 처리: 낮은 score 후보 중 랜덤
- 선택 후 처리: 선택된 광고의 score를 `ZINCRBY 1`로 증가

즉, 매 요청마다 "지금까지 덜 노출된 광고"를 우선 선택한다.

```mermaid
flowchart TD
    A["Ad request"] --> B["Load eligible ad ids"]
    B --> C["Redis Lua script"]
    C --> D["Read exposure score"]
    D --> E["Pick minimum score group"]
    E --> F["Random tie-break"]
    F --> G["Increment selected ad score"]
    G --> H["Return selected ad id"]
```

## 왜 Redis인가?

노출 선택은 클릭 과금보다 훨씬 많은 트래픽을 받는다.

PostgreSQL에서 매 노출마다 `SELECT ... ORDER BY exposure_count ASC`와 `UPDATE exposure_count = exposure_count + 1`을 처리하면 다음 문제가 생긴다.

- 특정 슬롯 row가 hot row가 된다.
- DB write IOPS가 노출 트래픽에 의해 급증한다.
- 광고 선택 latency가 DB lock과 storage latency에 영향을 받는다.
- 과금 트랜잭션과 노출 카운터가 같은 DB 자원을 두고 경쟁한다.

Redis는 메모리 기반이고 단일 key 연산을 빠르게 처리하므로, "최근 노출 균등화용 카운터"에 적합하다.

## 원자성이 필요한 이유

다음 로직을 애플리케이션에서 여러 명령으로 나누면 race condition이 생긴다.

```text
1. 가장 적게 노출된 광고 조회
2. 광고 선택
3. 선택 광고 카운터 증가
```

광고 서버 100대가 동시에 같은 슬롯을 처리하면 모두 같은 최저 score 광고를 읽고 같은 광고를 선택할 수 있다. 그러면 균등화가 깨진다.

따라서 선택과 증가를 Redis Lua script 하나로 묶는다.

```mermaid
sequenceDiagram
    participant S1 as Ad Server 1
    participant S2 as Ad Server 2
    participant R as Redis

    S1->>R: EVAL pick-and-increment
    R-->>S1: ad-10

    S2->>R: EVAL pick-and-increment
    R-->>S2: ad-11
```

Redis는 Lua script를 실행하는 동안 다른 명령을 끼워 넣지 않는다. 그래서 "선택한 광고를 곧바로 증가"하는 동작이 원자적으로 처리된다.

## Lua script 흐름

개념적인 흐름은 다음과 같다.

```text
입력:
- key: fair:{slot_id}:{window}:exposures
- candidate ad ids
- ttl seconds

처리:
1. 후보 광고가 sorted set에 없으면 score 0으로 추가한다.
2. 후보 중 가장 낮은 score를 찾는다.
3. 같은 score 후보 중 하나를 랜덤 선택한다.
4. 선택된 광고 score를 1 증가시킨다.
5. key TTL을 설정한다.
6. 선택된 ad_id를 반환한다.
```

주의할 점은 모든 활성 광고를 Redis sorted set에 미리 넣어둘 필요가 없다는 것이다. 요청 시점의 후보 목록을 Lua에 넘기고, script 안에서 없는 member만 0으로 초기화하면 된다.

## 시간 윈도우

전체 기간 누적 카운터 하나로 균등화하면 문제가 생긴다.

예를 들어 광고 A가 오래전부터 많이 노출되었고, 광고 B가 방금 등록되었다면 B가 한동안 과도하게 노출될 수 있다. 또는 오래된 누적치 때문에 새 운영 정책이 반영되기 어렵다.

그래서 최근 윈도우 기준으로 균등화한다.

권장 예시:

```text
fair:slot-main:2026061403:exposures     # 1시간 윈도우
fair:slot-main:202606140330:exposures   # 1분 또는 5분 윈도우
```

운영에서는 보통 짧은 윈도우와 긴 윈도우를 함께 본다.

- 짧은 윈도우: 순간적인 쏠림 방지
- 긴 윈도우: 전체적인 균등성 유지

초기 구현은 1분 또는 5분 윈도우 하나로 시작하고, 트래픽이 커지면 다중 윈도우 점수를 조합한다.

## 다중 윈도우 점수

한 가지 윈도우만 쓰면 튀는 현상이 생길 수 있다.

예를 들어 1분 윈도우만 사용하면 매 분마다 카운터가 리셋되어 순간적으로 특정 광고가 몰릴 수 있다. 반대로 1시간 윈도우만 사용하면 초 단위 쏠림을 막기 어렵다.

그래서 score를 이렇게 계산할 수 있다.

```text
effective_score =
  exposure_1m * 0.7
  + exposure_1h * 0.3
```

단, Redis sorted set 하나가 복합 score를 자동으로 계산해주지는 않는다. 이 방식은 Lua에서 여러 key를 읽어 후보별 effective score를 계산해야 한다.

초기 단계에서는 단일 윈도우로 충분하고, 운영 지표에서 쏠림이 보이면 다중 윈도우로 확장한다.

## 균등 노출과 예산 상태

Redis 균등화 후보에는 반드시 예산이 남아 있는 광고만 들어가야 한다.

하지만 Redis의 잔액 캐시만 믿으면 안 된다. Redis 값이 늦게 갱신되거나 유실될 수 있기 때문이다.

권장 구조:

```mermaid
flowchart LR
    A["Ad catalog cache"] --> B["Eligible candidates"]
    C["Budget availability cache"] --> B
    B --> D["Redis fair picker"]
    D --> E["Selected ad"]
    E --> F["Click billing path validates real budget"]
```

노출 단계에서는 Redis/캐시로 빠르게 후보를 줄이고, 클릭 과금 단계에서는 PostgreSQL 원장 또는 reservation 상태로 최종 검증한다.

즉:

- 노출 균등화: Redis 기준으로 빠르게 처리
- 과금 정합성: PostgreSQL 트랜잭션 기준으로 처리

## 가중치가 필요한 경우

요구사항이 "최대한 균등"이면 모든 광고 weight를 1로 보면 된다.

나중에 다음 요구사항이 생기면 weighted fairness가 필요하다.

- 광고주가 더 많은 예산을 충전한 만큼 더 많이 노출하고 싶다.
- 광고 품질 점수나 CTR이 높은 광고를 더 자주 노출하고 싶다.
- 캠페인별 목표 노출량이 다르다.
- 시간대별 pacing을 하고 싶다.

이때는 단순 exposure count 대신 "기대 노출 대비 실제 노출"을 score로 둔다.

```text
fairness_debt = actual_exposure / target_weight
```

`fairness_debt`가 낮은 광고를 먼저 노출하면 weighted round robin과 비슷한 효과를 얻는다.

## Redis 장애 시 정책

Redis는 과금 원장이 아니므로 장애 시 선택지는 두 가지다.

### 1. Fail closed

Redis 장애가 나면 광고 노출을 중단하거나 fallback 광고만 보여준다.

장점:

- 균등성 깨짐이 작다.
- 과도한 쏠림을 막기 쉽다.

단점:

- 광고 수익 손실이 생긴다.

### 2. Fail open

Redis 장애가 나면 로컬 랜덤 선택이나 캐시된 round robin으로 임시 처리한다.

장점:

- 광고 노출 가용성이 높다.

단점:

- 장애 시간 동안 균등성이 깨질 수 있다.
- 사후 reconciliation과 보정이 필요하다.

대형 서비스에서는 보통 fail open을 선택하되, 장애 중 노출에는 별도 marker를 남겨 사후 분석할 수 있게 한다.

## Reconciliation

Redis 카운터는 빠르지만 영속 원장이 아니다.

따라서 노출 이벤트는 Kafka/ClickHouse에 비동기로 적재하고, Redis 카운터와 분석 집계를 비교한다.

검증 예시:

```text
Redis count(slot, ad, window)
vs
ClickHouse count(exposure_events where slot_id = ? and ad_id = ? and window = ?)
```

차이가 크면 다음 가능성을 본다.

- Redis TTL이 너무 짧다.
- 광고 서버가 Redis 증가 후 응답 전에 실패했다.
- 노출 로그 이벤트 발행이 누락되었다.
- 중복 노출 로그가 적재되었다.
- 특정 region의 Redis shard가 불안정했다.

## 보장 수준

Redis로 보장할 수 있는 것:

- 같은 Redis shard 안에서 선택과 카운터 증가의 원자성
- 최근 윈도우 기준의 실시간 균등화
- 다중 광고 서버 환경에서의 쏠림 완화

Redis만으로 보장하기 어려운 것:

- 전 세계 multi-region의 완벽한 실시간 균등성
- 과금 정합성
- 장애 중 유실 없는 노출 원장
- 광고주 예산 초과 방지의 최종 보장

따라서 Redis는 "빠른 노출 제어면"이고, PostgreSQL/Kafka/ClickHouse가 각각 정합성, 이벤트 전달, 분석 검증을 담당한다.

## 초기 구현 권장안

1. 슬롯별 활성 광고 후보는 DB에서 직접 조회하지 말고 캐시한다.
2. `fair:{slot_id}:{yyyyMMddHHmm}:exposures` sorted set을 사용한다.
3. Redis Lua로 후보 초기화, 최소 score 선택, 랜덤 tie-break, 카운터 증가를 한 번에 처리한다.
4. 선택된 광고의 노출 이벤트를 Kafka로 비동기 발행한다.
5. 클릭 과금 단계에서 예산을 다시 검증한다.
6. ClickHouse 집계와 Redis 카운터를 비교하는 reconciliation 지표를 만든다.

이 구조는 완벽한 수학적 균등성보다 운영 가능한 균등성을 목표로 한다. 대용량 트래픽에서는 이 접근이 latency, 확장성, 장애 대응 사이의 균형이 좋다.

## 구현 스케치

광고 서버는 요청마다 DB를 직접 조회하지 않는다. 대신 광고 카탈로그 캐시에서 해당 슬롯의 후보 광고를 가져오고, Redis에는 노출 균등화용 카운터만 둔다.

```text
eligible ads cache:
slot-main -> [ad-1, ad-2, ad-3]

Redis:
fair:slot-main:202606140310:exposures
  ad-1 -> 120
  ad-2 -> 119
  ad-3 -> 120
```

요청이 오면 `ad-2`가 가장 적게 노출되었으므로 먼저 선택된다. 선택 직후 score를 120으로 올린다.

### Redis key

```text
fair:{slot_id}:{yyyyMMddHHmm}:exposures
```

예시:

```text
fair:blog-top-banner:202606140310:exposures
```

TTL은 윈도우보다 조금 길게 둔다.

```text
1분 윈도우라면 TTL 10분
5분 윈도우라면 TTL 30분
```

TTL을 길게 두는 이유는 집계 지연, 로그 비교, 장애 분석 시 최근 카운터를 잠깐 더 볼 수 있게 하기 위해서다.

### Lua script 의사코드

```lua
-- KEYS[1] = fair zset key
-- ARGV[1] = ttl seconds
-- ARGV[2..n] = candidate ad ids

local key = KEYS[1]
local ttl = tonumber(ARGV[1])

local minScore = nil
local winners = {}

for i = 2, #ARGV do
  local adId = ARGV[i]
  local score = redis.call('ZSCORE', key, adId)

  if not score then
    score = 0
    redis.call('ZADD', key, 0, adId)
  else
    score = tonumber(score)
  end

  if minScore == nil or score < minScore then
    minScore = score
    winners = {adId}
  elseif score == minScore then
    table.insert(winners, adId)
  end
end

if #winners == 0 then
  return nil
end

local selected = winners[math.random(#winners)]
redis.call('ZINCRBY', key, 1, selected)
redis.call('EXPIRE', key, ttl)

return selected
```

이 script가 중요한 이유는 `최소 노출 광고 선택`과 `카운터 증가`가 하나의 원자 연산으로 묶이기 때문이다.

### 애플리케이션 흐름

```text
1. request(slot_id)
2. local/ad-catalog cache에서 후보 광고 조회
3. 예산 가능 상태, 어뷰징 정책, 타겟팅 조건으로 후보 필터링
4. Redis Lua로 가장 덜 노출된 광고 선택 및 카운터 증가
5. 선택 광고 creative 반환
6. exposure event를 Kafka로 비동기 발행
```

```mermaid
sequenceDiagram
    participant A as Ad Server
    participant C as Ad Catalog Cache
    participant R as Redis
    participant K as Kafka

    A->>C: slot 후보 조회
    C-->>A: eligible ad ids
    A->>R: Lua pick-and-increment
    R-->>A: selected ad id
    A->>K: exposure event async
    A-->>A: creative 반환
```

### 후보 수가 매우 많을 때

후보 광고가 수천 개 이상이면 매 요청마다 모든 후보를 Lua `ARGV`로 넘기는 방식이 부담이 된다.

이때는 다음 최적화를 고려한다.

1. 슬롯별 후보를 shard로 나눈다.
2. 후보 중 일부만 샘플링해서 최소 노출 광고를 고른다.
3. Redis sorted set에 활성 후보를 미리 동기화한다.
4. 광고 카탈로그 변경 이벤트가 발생할 때 Redis 후보 set을 갱신한다.

대용량 시스템에서는 "전체 후보 중 완전한 최솟값"보다 "충분히 좋은 후보 샘플에서 최솟값"이 latency와 균등성 사이의 균형이 좋을 때가 많다.

## 예산 만료 시 Redis 처리

광고 예산이 소진되거나 캠페인이 중단되면 해당 광고는 노출 후보에서 제외되어야 한다.

중요한 점은 "만료된 광고 제거"와 "나머지 광고 카운터 초기화"는 다른 문제라는 것이다.

```text
해야 하는 것:
- 만료 광고를 eligible candidate에서 제외한다.
- 필요하면 Redis 후보 set과 현재 윈도우 zset에서 해당 ad_id를 제거한다.

하지 않는 것이 좋은 것:
- 남아 있는 광고들의 노출 score를 전부 0으로 초기화한다.
```

남아 있는 광고들의 score를 0으로 초기화하면 현재 윈도우에서 이미 쌓인 균등화 정보가 사라진다. 그러면 리셋 직후 요청이 특정 광고로 다시 몰릴 수 있다.

### source of truth

예산 만료 여부의 source of truth는 Redis가 아니다.

```text
PostgreSQL / billing state
-> 예산 소진 확정
-> AD_BUDGET_EXHAUSTED event
-> ad catalog cache invalidation
-> Redis candidate에서 제거
```

Redis는 빠른 노출 제어용 캐시다. 따라서 Redis에서 빠졌다고 예산 소진이 확정되는 것이 아니라, 예산 소진이 확정되었기 때문에 Redis에서 빠지는 것이다.

### Redis에서 실제로 제거할 대상

구현 방식에 따라 제거 대상이 조금 다르다.

#### 후보를 애플리케이션 캐시에서 넘기는 방식

Lua script에 요청마다 eligible ad ids를 넘긴다면, 만료 광고는 애플리케이션 후보 목록에서만 빠져도 된다.

```text
before:
eligible = [ad-1, ad-2, ad-3]

ad-2 budget exhausted

after:
eligible = [ad-1, ad-3]
```

이 경우 `fair:{slot}:{window}:exposures` zset 안에 `ad-2`가 남아 있어도 Lua에 후보로 전달되지 않으므로 선택되지 않는다. zset은 TTL로 자연 정리된다.

그래도 메모리와 운영 가시성을 위해 현재 윈도우 key에서 `ZREM ad-2`를 해도 된다.

#### Redis 후보 set을 따로 두는 방식

Redis에 슬롯별 후보 set을 관리한다면 반드시 제거해야 한다.

```text
SREM eligible:slot-main ad-2
ZREM fair:slot-main:202606140310:exposures ad-2
```

다만 과거 윈도우 key까지 모두 지울 필요는 없다. TTL로 사라지게 두는 편이 단순하다.

### 충전 후 재활성화

광고주가 충전해서 광고가 다시 활성화될 수 있다.

이때 score를 무조건 0으로 넣으면 새로 들어온 광고가 한동안 과도하게 노출될 수 있다.

권장 초기화:

```text
새로 활성화된 광고 score = 현재 active 광고들의 min score
```

또는 더 보수적으로:

```text
새로 활성화된 광고 score = 현재 active 광고들의 average score
```

`min score`는 균등하게 따라붙게 하는 방식이고, `average score`는 재활성화 직후 과도한 몰림을 더 줄이는 방식이다.

초기 구현에서는 `min score`로 시작하는 것이 단순하다.

## 신규 광고 추가 시 처리

새 광고가 슬롯에 추가되는 경우도 재활성화와 비슷하게 다룬다.

중요한 질문은 다음이다.

```text
새 광고를 현재 윈도우에서 기존 광고들과 같은 출발선에 둘 것인가?
아니면 이번 윈도우에서 부족한 노출을 따라잡게 할 것인가?
```

새 광고 score를 무조건 0으로 넣으면 기존 광고들이 이미 수백 번 노출된 상황에서 새 광고가 연속으로 선택될 수 있다.

예시:

```text
existing:
ad-1 -> 500
ad-2 -> 502
ad-3 -> 501

new:
ad-4 -> 0
```

이렇게 넣으면 `ad-4`가 500회 근처까지 계속 우선 선택될 수 있다. 이는 수학적으로는 "현재 윈도우 내 균등"에 가까워지는 행동이지만, 실제 서비스에서는 새 광고 burst가 생긴다.

### 초기 score 정책

권장 정책은 세 가지다.

#### 1. min score로 시작

```text
new_ad_score = min(active_ad_scores)
```

예시:

```text
ad-1 -> 500
ad-2 -> 502
ad-3 -> 501
ad-4 -> 500
```

장점:

- 구현이 쉽다.
- 새 광고가 바로 경쟁에 참여한다.
- 기존 최저 노출 광고와 같은 수준에서 시작한다.

단점:

- 트래픽이 매우 큰 슬롯에서는 추가 직후 약간의 쏠림이 생길 수 있다.

초기 구현 추천안이다.

#### 2. average score로 시작

```text
new_ad_score = average(active_ad_scores)
```

예시:

```text
ad-1 -> 500
ad-2 -> 502
ad-3 -> 501
ad-4 -> 501
```

장점:

- 신규 광고 burst를 더 줄인다.
- 대형 슬롯에서 안정적이다.

단점:

- 새 광고가 최저 노출 광고보다 조금 늦게 선택될 수 있다.

#### 3. warm-up으로 시작

새 광고에 바로 100% 가중치를 주지 않고, 몇 분 동안 서서히 참여시킨다.

```text
0~1분: weight 0.2
1~3분: weight 0.5
3~5분: weight 0.8
5분 이후: weight 1.0
```

장점:

- 품질 검증 전 광고가 갑자기 많이 노출되는 것을 막는다.
- 어뷰징/잘못된 소재/랜딩 장애에 대한 blast radius를 줄인다.

단점:

- 구현이 복잡하다.
- 단순 균등 노출 요구사항에는 과할 수 있다.

대형 서비스에서는 warm-up이 안전하다.

### 구현 방식

광고가 새로 추가되면 source of truth인 DB에서 `AD_ACTIVATED` 또는 `AD_CREATED` 이벤트가 발생한다고 본다.

```mermaid
flowchart LR
    A["Admin creates ad"] --> B["PostgreSQL"]
    B --> C["AD_ACTIVATED event"]
    C --> D["Ad catalog cache update"]
    D --> E["Redis candidate update"]
```

후보를 애플리케이션 캐시에서 넘기는 방식이라면 Redis 후보 set 갱신은 필요 없다. 광고 카탈로그 캐시에 새 광고가 반영되면 다음 요청부터 Lua 후보에 포함된다.

다만 Lua에서 새 member를 처음 발견했을 때 score를 0으로 넣지 말고, 현재 후보들의 `min score`로 넣는 편이 좋다.

```text
if ad_id is missing in zset:
  initial_score = min(existing candidate scores)
  ZADD key initial_score ad_id
```

Redis에 후보 set을 따로 관리한다면 다음 식으로 반영한다.

```text
SADD eligible:slot-main ad-4
ZADD fair:slot-main:202606140310:exposures {initial_score} ad-4
```

과거 윈도우 key에는 새 광고를 넣지 않는다. 현재 윈도우와 앞으로 생성될 윈도우에서만 참여하면 된다.

### 초기 권장안

학습용 MVP에서는 다음 정책이 가장 단순하다.

```text
신규 광고 initial score = 현재 active 후보들의 min score
```

운영형 확장에서는 다음 정책을 권장한다.

```text
신규 광고 initial score = average score
+ 3~5분 warm-up
+ 소재/랜딩 품질 검증 통과 후 full traffic
```
