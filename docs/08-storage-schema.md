# 데이터 저장소와 스키마 초안

초기 기준 DB는 PostgreSQL을 가정한다. 금액과 원장 정합성이 중요하므로 과금 기준 데이터는 트랜잭션 DB에 둔다.

## 테이블 개요

```mermaid
erDiagram
    advertisers ||--o{ ads : owns
    ads ||--o{ ad_exposures : served
    ads ||--o{ ad_clicks : clicked
    ads ||--o{ billing_ledger : billed
    ad_exposures ||--o{ ad_clicks : produces
    ad_clicks ||--o| abuse_decisions : evaluated
```

## advertisers

```sql
create table advertisers (
    id uuid primary key,
    name varchar(200) not null,
    status varchar(40) not null,
    created_at timestamptz not null,
    updated_at timestamptz not null
);
```

## ads

```sql
create table ads (
    id uuid primary key,
    advertiser_id uuid not null references advertisers(id),
    title varchar(200) not null,
    image_url text not null,
    landing_url text not null,
    cost_per_click bigint not null,
    charged_amount bigint not null default 0,
    spent_amount bigint not null default 0,
    balance_amount bigint not null default 0,
    status varchar(60) not null,
    start_at timestamptz,
    end_at timestamptz,
    created_at timestamptz not null,
    updated_at timestamptz not null,
    constraint ads_cpc_positive check (cost_per_click > 0),
    constraint ads_amount_non_negative check (
        charged_amount >= 0
        and spent_amount >= 0
        and balance_amount >= 0
    )
);

create index idx_ads_status_budget
    on ads(status, balance_amount);
```

## ad_exposures

```sql
create table ad_exposures (
    id uuid primary key,
    ad_id uuid not null references ads(id),
    slot_id varchar(100) not null,
    publisher_id varchar(100) not null,
    request_id varchar(120),
    viewer_key_hash varchar(128),
    ip_hash varchar(128),
    user_agent_hash varchar(128),
    page_url text,
    referer text,
    served_at timestamptz not null
);

create index idx_ad_exposures_ad_time
    on ad_exposures(ad_id, served_at desc);

create unique index uq_ad_exposures_request
    on ad_exposures(request_id)
    where request_id is not null;
```

## ad_clicks

```sql
create table ad_clicks (
    id uuid primary key,
    click_id varchar(160) not null,
    exposure_id uuid references ad_exposures(id),
    ad_id uuid not null references ads(id),
    status varchar(60) not null,
    decision_reason varchar(80) not null,
    ip_hash varchar(128),
    viewer_key_hash varchar(128),
    user_agent_hash varchar(128),
    clicked_at timestamptz not null,
    created_at timestamptz not null
);

create unique index uq_ad_clicks_click_id
    on ad_clicks(click_id);

create unique index uq_ad_clicks_billable_exposure
    on ad_clicks(exposure_id)
    where status = 'BILLABLE';

create index idx_ad_clicks_ad_time
    on ad_clicks(ad_id, clicked_at desc);
```

`uq_ad_clicks_billable_exposure`는 한 노출에서 과금 클릭을 하나로 제한한다. PostgreSQL 부분 인덱스를 활용한다.

## billing_ledger

```sql
create table billing_ledger (
    id uuid primary key,
    ad_id uuid not null references ads(id),
    click_id varchar(160),
    type varchar(40) not null,
    amount bigint not null,
    balance_after bigint not null,
    memo text,
    request_id varchar(160),
    created_at timestamptz not null,
    constraint billing_amount_positive check (amount > 0),
    constraint billing_balance_non_negative check (balance_after >= 0)
);

create unique index uq_billing_click_debit
    on billing_ledger(click_id)
    where type = 'CLICK_DEBIT';

create unique index uq_billing_request
    on billing_ledger(request_id)
    where request_id is not null;

create index idx_billing_ad_time
    on billing_ledger(ad_id, created_at desc);
```

충전 API도 `request_id`를 받아 멱등 처리한다.

## abuse_decisions

```sql
create table abuse_decisions (
    id uuid primary key,
    click_id varchar(160) not null,
    ad_id uuid not null references ads(id),
    decision varchar(40) not null,
    reason_code varchar(80) not null,
    score integer,
    details_json jsonb,
    created_at timestamptz not null
);

create index idx_abuse_decisions_ad_time
    on abuse_decisions(ad_id, created_at desc);

create index idx_abuse_decisions_reason
    on abuse_decisions(reason_code, created_at desc);
```

## outbox_events

```sql
create table outbox_events (
    id uuid primary key,
    aggregate_type varchar(80) not null,
    aggregate_id varchar(160) not null,
    event_type varchar(120) not null,
    payload_json jsonb not null,
    status varchar(40) not null,
    created_at timestamptz not null,
    published_at timestamptz
);

create index idx_outbox_status_time
    on outbox_events(status, created_at);
```

outbox는 DB 트랜잭션과 함께 이벤트를 저장하고, 별도 워커가 ClickHouse 등 분석 저장소로 전달한다.

## ClickHouse 분석 테이블 예시

과금 기준이 아니라 리포팅용이다.

```sql
create table ad_events (
    event_date Date,
    event_time DateTime,
    event_type LowCardinality(String),
    ad_id UUID,
    slot_id String,
    publisher_id String,
    status LowCardinality(String),
    reason_code LowCardinality(String)
) engine = MergeTree
partition by event_date
order by (ad_id, event_time);
```

## 마이그레이션 도구

Spring Boot 프로젝트에서는 Flyway 또는 Liquibase를 권장한다.

초기 권장:

- Flyway
- `src/main/resources/db/migration/V1__init_ad_billing.sql`

## 정합성 점검 쿼리

광고 잔액과 원장 대조:

```sql
select
    a.id,
    a.balance_amount,
    coalesce(sum(
        case
            when l.type = 'CHARGE' then l.amount
            when l.type = 'CLICK_DEBIT' then -l.amount
            when l.type = 'REFUND' then l.amount
            when l.type = 'ADJUSTMENT' then l.amount
            else 0
        end
    ), 0) as ledger_balance
from ads a
left join billing_ledger l on l.ad_id = a.id
group by a.id, a.balance_amount
having a.balance_amount <> coalesce(sum(
    case
        when l.type = 'CHARGE' then l.amount
        when l.type = 'CLICK_DEBIT' then -l.amount
        when l.type = 'REFUND' then l.amount
        when l.type = 'ADJUSTMENT' then l.amount
        else 0
    end
), 0);
```
