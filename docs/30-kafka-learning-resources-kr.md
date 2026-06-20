# 국내 기술 블로그 Kafka 학습 자료

국내 빅테크/플랫폼 기업의 Kafka 관련 자료를 학습 순서에 맞춰 정리한다.

## 먼저 볼 자료

### 1. 우아한형제들: 우리 팀은 카프카를 어떻게 사용하고 있을까

링크: https://techblog.woowahan.com/17386/

추천 이유:

- Kafka 기본 개념을 실제 배달 도메인에 연결해서 설명한다.
- Transactional Outbox Pattern을 다룬다.
- Debezium 기반 CDC와 Kafka 발행 정합성을 설명한다.
- Kafka Streams를 실시간 집계에 어떻게 쓰는지 보여준다.

이 프로젝트와 연결되는 주제:

- 클릭 과금 outbox
- Kafka key 기반 순서 보장
- 이벤트 누락 방지
- 분석용 토픽 분리
- Kafka Streams 기반 실시간 집계

## 토스증권 Realtime Data Team 시리즈

토스증권 자료는 Kafka를 운영 관점에서 깊게 다룬다. 단순 producer/consumer 사용법보다, 실제 금융권 수준의 장애 대응과 실시간 데이터 파이프라인 운영을 공부하기 좋다.

### 2. Apache Kafka 데이터센터 이중화 구성 #1

링크: https://toss.tech/article/kafka-distribution-1

핵심 주제:

- Kafka 이중화 필요성
- Active-Active vs Stretched Cluster
- Kafka 장애 상황에서의 서비스 가용성
- producer/consumer 데이터센터 전환 전략

이 프로젝트와 연결되는 주제:

- 빅테크급 트래픽에서 Kafka 장애를 어떻게 견딜 것인가
- 클릭/과금 이벤트 파이프라인을 단일 Kafka 클러스터에 의존해도 되는가

### 3. Apache Kafka 데이터센터 이중화 구성 #2: 데이터 미러링

링크: https://toss.tech/article/kafka-distribution-2

핵심 주제:

- Kafka MirrorMaker2
- Active-Active 양방향 미러링
- 동일 토픽명 유지
- 미러링 무한 루프 방지
- Kafka Connect Sink Connector 활용
- DLQ와 모니터링

이 프로젝트와 연결되는 주제:

- 클릭 이벤트를 여러 region으로 복제할 때의 중복/루프 문제
- Kafka header를 활용한 source region 추적

### 4. Apache Kafka 데이터센터 이중화 구성 #3: Offset Sync

링크: https://toss.tech/article/kafka-distribution-3

핵심 주제:

- consumer offset의 의미
- 이중화 클러스터에서 offset sync가 필요한 이유
- MirrorMaker2 offset sync 방식
- consumer failover 시 중복 처리와 유실 방지

이 프로젝트와 연결되는 주제:

- 과금 consumer가 다른 Kafka 클러스터로 넘어갈 때 어디서부터 읽어야 하는가
- offset은 Kafka 내부 값이지만, 비즈니스 정합성은 DB 멱등성으로 보완해야 한다.

### 5. ksqlDB를 활용한 증권사의 실시간 데이터 처리하기

링크: https://toss.tech/article/ksqldb-realtime-data

핵심 주제:

- Kafka ecosystem 위의 실시간 데이터 처리
- Spark/Flink/ksqlDB 비교 관점
- SQL 기반 스트림 처리의 생산성
- Kafka 기반 H/A와 offset 관리

이 프로젝트와 연결되는 주제:

- 클릭 로그 실시간 집계
- Kafka Streams/ksqlDB와 ClickHouse 역할 분리

### 6. ksqlDB 실시간 Join으로 뉴스 추천 만들기

링크: https://toss.tech/article/ksqldb-realtime-data-2

핵심 주제:

- 실시간 로그 필터링
- impression/click 로그 조합
- CTR 계산에 필요한 이벤트 가공
- 실시간 추천 시스템의 입력 데이터 생성

이 프로젝트와 연결되는 주제:

- 광고 노출 이벤트와 클릭 이벤트 join
- CTR 기반 품질 점수 계산
- 어뷰징 signal 생성

### 7. 대규모 CDC Pipeline 운영을 위한 Debezium 개선 여정

링크: https://toss.tech/article/cdc_pipeline

핵심 주제:

- CDC 운영 지표
- Source-to-Target latency
- Events per second
- CDC pipeline scalability
- Data consistency

이 프로젝트와 연결되는 주제:

- PostgreSQL outbox -> Debezium -> Kafka 구조
- CDC lag 모니터링
- outbox event 발행 지연과 장애 대응

### 8. SLASH 23: Kafka 이중화로 다양한 장애 상황 완벽 대처하기

링크: https://toss.im/slash-23/session-detail/B2-6

YouTube: https://youtu.be/Pzkioe7Dvo4

핵심 주제:

- Kafka IDC 이중화
- 장애 상황에서의 가용성
- 금융 서비스에서 Kafka 운영

## 같이 보면 좋은 발표

우아한형제들 글의 참고 자료로 소개된 발표들이다.

- Kafka를 활용한 이벤트 기반 아키텍처 구축
- Kafka Streams를 활용한 이벤트 스트림 처리 삽질기

링크는 우아한형제들 글의 하단 참고 자료 섹션에서 확인할 수 있다.

## 현재 검색에서 확인한 점

카카오, 당근, 네이버 D2, NHN Cloud Meetup의 공식 블로그/검색 결과에서는 Kafka 단독 심화 글이 바로 확인되지 않았다. 나중에 검색할 때는 다음 키워드로 다시 찾으면 좋다.

```text
site:tech.kakao.com kafka
site:medium.com/daangn kafka
site:d2.naver.com kafka
site:meetup.nhncloud.com kafka
```

공식 채널에서 확인 가능한 자료가 새로 나오면 이 문서에 추가한다.

## 추천 학습 순서

1. 우아한형제들 글로 Kafka, Outbox, Kafka Streams의 전체 감을 잡는다.
2. 토스증권 ksqlDB 글로 실시간 데이터 처리의 사용 사례를 본다.
3. 토스증권 CDC 글로 Debezium 운영 지표를 익힌다.
4. 토스증권 Kafka 이중화 1편으로 Active-Active와 Stretched Cluster 차이를 공부한다.
5. 2편 데이터 미러링으로 MirrorMaker2와 미러링 루프 방지를 공부한다.
6. 3편 Offset Sync로 consumer failover와 offset 동기화를 공부한다.
7. SLASH 23 영상을 보며 아키텍처 판단 과정을 복습한다.

이 프로젝트의 다음 실습으로는 `CLICK_BILLING_REQUESTED` consumer를 실제 과금 worker로 전환하고, 이후 ClickHouse 적재와 Kafka Streams/ksqlDB 실시간 집계를 붙이면 좋다.


