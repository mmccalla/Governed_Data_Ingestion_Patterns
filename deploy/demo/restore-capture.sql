-- All cooperating PositionStore mutation transactions hold the shared lock
-- with this key (RESTORE_CAPTURE_LOCK_KEY). Try once, don't wait while holding
-- the exclusive lock. Release it before archive wait and recovery.
begin isolation level read committed;
set local statement_timeout = '15s';
set local timezone = 'UTC';
set local idle_in_transaction_session_timeout = '5s';
select pg_try_advisory_xact_lock(7304911002) as locked \gset
\if :locked
  :inventory_query
  \gset
  select pg_create_restore_point(:'point') as target_lsn \gset
  select jsonb_build_object('inventory', :'inventory'::jsonb,
                            'target_wal', pg_walfile_name(:'target_lsn'::pg_lsn),
                            'target_lsn', :'target_lsn');
  commit;
\else
  rollback;
  \echo busy
\endif
