-- +goose Up
-- the held price of a start window longer than its package's own minutes
create table price_window_quotes (
    estimate_id uuid not null,                 -- no foreign key, an estimate may be pruned first
    package_id text not null,
    minutes integer not null check (minutes > 0),
    provider text not null,
    size_name text not null,
    cost_micros bigint not null,
    price_micros bigint not null,
    hourly_micros bigint not null default 0,
    quoted_at timestamptz not null default now(),
    order_id text,                             -- the order that claimed it, null for none
    primary key (estimate_id, package_id, minutes)
);

create index price_window_quotes_quoted_at_idx on price_window_quotes (quoted_at);

-- +goose Down
drop table price_window_quotes;
