-- +goose Up
-- a long query holding placements makes the deploy fail instead of queueing every query behind it
set local lock_timeout = '5s';

-- when an outage's sandbox died by its provider's reading, null for any other end
alter table placements add column died_at timestamptz;

-- an outage that refunds every order of the placement in full, used or not
alter table placements add column full_refund boolean not null default false;

-- +goose Down
alter table placements drop column full_refund;
alter table placements drop column died_at;
