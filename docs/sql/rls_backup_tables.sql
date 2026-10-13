-- ============================================================
-- Lock down the 2026-04-26 backup snapshot tables.
--
-- Why: both tables sit in `public`, are exposed through the Data
-- API, and have RLS disabled — so the app's public anon key can
-- read them. Verified live on 2026-10-13: both return HTTP 200
-- through /rest/v1/<table> with only the public anon key.
--
-- Fix: enable RLS (no policies = nobody reads it) and revoke the
-- public roles explicitly. service_role keeps access (it bypasses
-- RLS) for admin/edge-function use.
--
-- IDEMPOTENT: safe to re-run. Paste into:
-- https://supabase.com/dashboard/project/uavbphkhomblzkjfuaot/sql/new
-- ============================================================

-- 1) backup_journalist_dedupe_candidates_20260426
alter table if exists public.backup_journalist_dedupe_candidates_20260426
  enable row level security;
revoke all on table public.backup_journalist_dedupe_candidates_20260426
  from anon, authenticated;
grant all on table public.backup_journalist_dedupe_candidates_20260426
  to service_role;

-- 2) backup_creators_full_20260426
alter table if exists public.backup_creators_full_20260426
  enable row level security;
revoke all on table public.backup_creators_full_20260426
  from anon, authenticated;
grant all on table public.backup_creators_full_20260426
  to service_role;

-- 3) Report any other public table still missing RLS, so you can see
--    whether more snapshots like these are lying around.
do $$
declare r record;
begin
  for r in
    select t.tablename
    from pg_tables t
    join pg_class c on c.relname = t.tablename
    join pg_namespace n on n.oid = c.relnamespace and n.nspname = t.schemaname
    where t.schemaname = 'public'
      and c.relkind in ('r', 'p')
      and c.relrowsecurity = false
    order by t.tablename
  loop
    raise notice 'RLS still disabled on public.%', r.tablename;
  end loop;
end $$;

-- 4) Verify (should return relrowsecurity = true for both rows)
select c.relname, c.relrowsecurity
from pg_class c
join pg_namespace n on n.oid = c.relnamespace and n.nspname = 'public'
where c.relname in (
  'backup_journalist_dedupe_candidates_20260426',
  'backup_creators_full_20260426'
)
order by c.relname;

-- 5) Once you've confirmed you no longer need the snapshots, drop them
--    outright — a six-month-old copy of the whole journalist/creator
--    directory is a liability with no upside.
-- drop table if exists public.backup_journalist_dedupe_candidates_20260426;
-- drop table if exists public.backup_creators_full_20260426;
