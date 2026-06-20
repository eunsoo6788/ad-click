create table if not exists ads (
    id varchar(36) primary key,
    title varchar(200) not null,
    cost_per_click bigint not null,
    charged_amount bigint not null default 0,
    spent_amount bigint not null default 0,
    balance_amount bigint not null default 0,
    status varchar(60) not null,
    created_at timestamp with time zone not null,
    updated_at timestamp with time zone not null,
    constraint ads_cpc_positive check (cost_per_click > 0),
    constraint ads_amount_non_negative check (
        charged_amount >= 0
        and spent_amount >= 0
        and balance_amount >= 0
    )
);

create table if not exists ad_clicks (
    id varchar(36) primary key,
    click_id varchar(160) not null,
    ad_id varchar(36) not null references ads(id),
    status varchar(60) not null,
    decision_reason varchar(80) not null,
    clicked_at timestamp with time zone not null,
    created_at timestamp with time zone not null,
    updated_at timestamp with time zone not null
);

create unique index if not exists uq_ad_clicks_click_id
    on ad_clicks(click_id);

create table if not exists billing_ledger (
    id varchar(36) primary key,
    ad_id varchar(36) not null references ads(id),
    click_id varchar(160),
    type varchar(40) not null,
    amount bigint not null,
    balance_after bigint not null,
    memo varchar(500),
    request_id varchar(160),
    created_at timestamp with time zone not null,
    constraint billing_amount_positive check (amount > 0),
    constraint billing_balance_non_negative check (balance_after >= 0)
);

create unique index if not exists uq_billing_click_debit
    on billing_ledger(click_id, type);

create unique index if not exists uq_billing_request
    on billing_ledger(request_id);

create index if not exists idx_billing_ad_time
    on billing_ledger(ad_id, created_at);

create table if not exists outbox_events (
    id varchar(36) primary key,
    aggregate_type varchar(80) not null,
    aggregate_id varchar(160) not null,
    event_type varchar(120) not null,
    topic varchar(160) not null,
    payload_json text not null,
    message_json text not null,
    status varchar(40) not null,
    attempt_count integer not null default 0,
    last_error varchar(1000),
    created_at timestamp with time zone not null,
    published_at timestamp with time zone
);

create index if not exists idx_outbox_events_status_time
    on outbox_events(status, created_at);

create table if not exists processed_kafka_messages (
    message_id varchar(160) primary key,
    topic varchar(160) not null,
    event_type varchar(120) not null,
    processed_at timestamp with time zone not null
);

create table if not exists ad_billing_summary (
    ad_id varchar(36) primary key,
    billed_click_count bigint not null default 0,
    billed_amount bigint not null default 0,
    last_click_id varchar(160),
    last_billed_at timestamp with time zone,
    updated_at timestamp with time zone not null
);

create table if not exists async_shadow_ad_state (
    ad_id varchar(36) primary key,
    cost_per_click bigint not null,
    initial_charged_amount bigint not null,
    shadow_spent_amount bigint not null default 0,
    shadow_balance_amount bigint not null,
    updated_at timestamp with time zone not null,
    constraint async_shadow_ad_state_non_negative check (
        cost_per_click > 0
        and initial_charged_amount >= 0
        and shadow_spent_amount >= 0
        and shadow_balance_amount >= 0
    )
);

create table if not exists async_shadow_billing_results (
    message_id varchar(160) primary key,
    click_id varchar(160) not null unique,
    ad_id varchar(36) not null,
    shadow_status varchar(60) not null,
    actual_status varchar(60),
    matched_actual boolean not null,
    amount bigint not null,
    shadow_balance_after bigint not null,
    reason varchar(120) not null,
    processed_at timestamp with time zone not null
);
