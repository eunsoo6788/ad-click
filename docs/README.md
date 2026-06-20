# Click Aggregation Server Docs

블로그 배너 광고용 클릭 집계/과금 서버 설계 문서입니다.

이 문서는 두 관점을 함께 다룹니다.

- 학습용 MVP: 현재 Spring Boot 프로젝트에서 직접 구현하며 트랜잭션, 멱등성, 테스트 하네스를 익힌다.
- 빅테크급 확장 설계: 초대형 노출/클릭 트래픽에서 어떤 병목이 생기고, 어떤 기술로 해결하는지 학습한다.

## 목표

- 광고 노출 요청마다 가능한 한 균등하게 광고를 선택한다.
- 유효 클릭이 발생하면 클릭 비용을 즉시 과금한다.
- 클릭 과금은 트랜잭션으로 보호하여 중복 차감, 음수 잔액, 유령 클릭을 막는다.
- 광고별 충전 금액이 모두 다를 수 있고, 잔액이 소진되면 광고 노출과 과금을 중단한다.
- 어뷰징 클릭을 탐지/차단하고, 차단 근거를 감사 가능하게 남긴다.
- 빅테크급 트래픽에서도 읽기 경로와 쓰기 경로가 서로를 막지 않도록 설계한다.
- 기술 선택 이유, 해결하는 문제, 실패 시 트러블슈팅 방법을 함께 기록한다.

## 문서 목록

1. [요구사항과 범위](./01-requirements.md)
2. [아키텍처](./02-architecture.md)
3. [도메인 모델과 상태](./03-domain-model.md)
4. [클릭 과금 트랜잭션](./04-click-billing-transaction.md)
5. [광고 노출 균등화 전략](./05-ad-serving-fairness.md)
6. [어뷰징 방어](./06-abuse-defense.md)
7. [API 계약 초안](./07-api-contract.md)
8. [데이터 저장소와 스키마 초안](./08-storage-schema.md)
9. [테스트 하네스와 검증 시나리오](./09-test-harness.md)
10. [구현 로드맵](./10-implementation-roadmap.md)
11. [빅테크급 대용량 트래픽 설계](./11-large-scale-traffic.md)
12. [기술 선택 이유와 학습 포인트](./12-technology-decisions.md)
13. [트러블슈팅 플레이북](./13-troubleshooting-playbook.md)
14. [비동기 과금과 Budget Reservation](./14-async-billing-budget-reservation.md)
15. [비동기 과금 학습 로드맵](./15-async-billing-learning-path.md)
16. [1단계 구현 노트: 동기 과금 모델](./16-step-1-sync-billing-implementation.md)
17. [2단계 구현 노트: Reconciliation 자동화](./17-step-2-reconciliation-automation.md)
18. [3단계 구현 노트: Polling Outbox](./18-step-3-polling-outbox.md)
19. [4단계 구현 노트: Kafka Outbox Sender](./19-step-4-kafka-outbox-sender.md)
20. [분석 Read Model 구현 노트: Kafka Consumer](./20-step-5-kafka-consumer-read-model.md)
21. [5단계 구현 노트: CDC Outbox와 Async Shadow Billing](./21-step-5-cdc-outbox-async-shadow.md)
22. [C4 아키텍처 모델](./22-c4-architecture.md)
23. [Kafka Producer/Consumer 보장 전략](./23-kafka-delivery-guarantees.md)
24. [비동기 결제 메시지 흐름 정리](./24-async-billing-message-flow.md)
25. [Redis 기반 광고 노출 균등화 설계](./25-redis-fair-exposure.md)
26. [Kafka Consumer와 Kafka Streams 차이](./26-kafka-vs-kafka-streams.md)
27. [클릭 집계와 로그: Kafka Streams vs ClickHouse](./27-click-aggregation-streams-vs-clickhouse.md)
28. [Kafka Streams State Store는 저장소인가?](./28-kafka-streams-state-store.md)
29. [Kafka Consumer 트랜잭션 보장 전략](./29-consumer-transaction-guarantee.md)
30. [국내 기술 블로그 Kafka 학습 자료](./30-kafka-learning-resources-kr.md)
31. [Transactional Outbox Deep Dive](./31-transactional-outbox-deep-dive.md)
32. [Producer/Consumer Exactly-Once와 Transaction 전략](./32-exactly-once-and-transaction-strategy.md)
33. [전체 아키텍처 설명 그림](./33-overall-architecture-diagram.md)
34. [사용자 아키텍처 그림 리뷰](./34-architecture-review-user-diagram.md)

## 기준 설계 요약

이 서버는 `노출 선택`과 `클릭 과금`을 분리한다.

- 노출 선택은 초고속 읽기 경로이므로 DB 직접 조회 대신 인메모리 광고 카탈로그, Redis/로컬 카운터, 비동기 로그 적재를 활용한다.
- 클릭 과금은 돈이 걸린 쓰기이므로 OLTP DB의 트랜잭션과 유니크 제약을 기준으로 처리한다.
- 클릭/노출 로그는 원본 이벤트로 보관하고, 분석성 집계는 Kafka와 ClickHouse 같은 로그/컬럼 저장소로 비동기 적재한다.
- 초대형 트래픽에서는 광고 예산 row가 hot spot이 되므로 wallet shard, budget reservation, idempotency table, outbox 패턴을 단계적으로 도입한다.

초기 구현은 단순성을 우선해 하나의 Spring Boot 서버에서 시작하되, 이벤트 적재와 분석 집계는 나중에 분리할 수 있게 경계를 둔다.
