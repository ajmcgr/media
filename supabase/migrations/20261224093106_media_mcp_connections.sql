-- MCP credentials are revocable capabilities, separate from Supabase sessions.
create table public.media_mcp_connections (
  id uuid primary key default gen_random_uuid(),
  user_id uuid not null references auth.users(id) on delete cascade,
  name text not null check (length(name) between 1 and 80),
  token_hash text not null unique check (token_hash ~ '^[a-f0-9]{64}$'),
  created_at timestamptz not null default now(),
  expires_at timestamptz not null default (now() + interval '30 days'),
  revoked_at timestamptz
);
create index media_mcp_connections_user on public.media_mcp_connections(user_id, created_at desc);
alter table public.media_mcp_connections enable row level security;
revoke all on public.media_mcp_connections from public, anon, authenticated;

-- A normal, active user session may manage only its own connections.
create function public.media_mcp_manage_connection(
  p_action text, p_name text default null, p_hash text default null, p_id uuid default null
) returns jsonb language plpgsql security definer set search_path = '' as $$
declare caller uuid := auth.uid(); result jsonb;
begin
  if caller is null or coalesce(auth.jwt()->>'role', '') <> 'authenticated'
    or auth.jwt()->>'client_id' is not null
    or coalesce((auth.jwt()->>'is_anonymous')::boolean, false)
    or not exists (select 1 from auth.sessions s where s.id::text = auth.jwt()->>'session_id'
      and s.user_id = caller and (s.not_after is null or s.not_after > now()))
    or not exists (select 1 from auth.users u where u.id = caller
      and (u.banned_until is null or u.banned_until <= now())) then
    raise exception 'Sign in to Media first' using errcode = '42501';
  end if;
  if p_action = 'create' then
    if p_hash is null or p_hash !~ '^[a-f0-9]{64}$' or p_name is null
      or length(btrim(p_name)) not between 1 and 80 then
      raise exception 'Invalid connection details' using errcode = '22023';
    end if;
    perform pg_advisory_xact_lock(hashtextextended('media-mcp-connections:' || caller, 0));
    if (select count(*) from public.media_mcp_connections where user_id = caller
      and revoked_at is null and expires_at > now()) >= 10 then
      raise exception 'Connection limit reached' using errcode = '22023';
    end if;
    insert into public.media_mcp_connections(user_id, name, token_hash)
      values (caller, btrim(p_name), p_hash)
      returning jsonb_build_object('id', id, 'name', name, 'created_at', created_at,
        'expires_at', expires_at, 'revoked_at', revoked_at) into result;
  elsif p_action = 'list' then
    select coalesce(jsonb_agg(row_data order by created_at desc), '[]'::jsonb) into result from (
      select created_at, jsonb_build_object('id', id, 'name', name, 'created_at', created_at,
        'expires_at', expires_at, 'revoked_at', revoked_at) row_data
      from public.media_mcp_connections where user_id = caller order by created_at desc limit 30
    ) c;
  elsif p_action = 'revoke' then
    update public.media_mcp_connections set revoked_at = coalesce(revoked_at, now())
      where id = p_id and user_id = caller;
    result := jsonb_build_object('revoked', found);
  else
    raise exception 'Invalid connection action' using errcode = '22023';
  end if;
  return result;
end;
$$;
revoke all on function public.media_mcp_manage_connection(text,text,text,uuid) from public, anon;
grant execute on function public.media_mcp_manage_connection(text,text,text,uuid) to authenticated;

-- This verifier is exclusively for trusted backend code, never for browser clients.
create function public.media_mcp_connection_owner(p_hash text)
returns uuid language sql stable security definer set search_path = '' as $$
  select c.user_id from public.media_mcp_connections c
  join auth.users u on u.id = c.user_id
  where c.token_hash = p_hash and c.revoked_at is null and c.expires_at > now()
    and (u.banned_until is null or u.banned_until <= now());
$$;
revoke all on function public.media_mcp_connection_owner(text) from public, anon, authenticated;
grant execute on function public.media_mcp_connection_owner(text) to service_role;

-- Limit provider-backed searches per account, even across multiple connections.
create table public.media_mcp_search_limits (
  user_id uuid primary key references auth.users(id) on delete cascade,
  minute timestamptz not null,
  searches integer not null
);
alter table public.media_mcp_search_limits enable row level security;
revoke all on public.media_mcp_search_limits from public, anon, authenticated;

create function public.media_mcp_claim_search(p_hash text)
returns jsonb language plpgsql security definer set search_path = '' as $$
declare
  caller uuid := public.media_mcp_connection_owner(p_hash);
  bucket timestamptz := date_trunc('minute', now());
  accepted integer;
begin
  if caller is null then return '{}'::jsonb; end if;
  insert into public.media_mcp_search_limits as limits(user_id, minute, searches)
    values (caller, bucket, 1)
    on conflict (user_id) do update
    set minute = excluded.minute, searches = case when limits.minute < excluded.minute then 1 else limits.searches + 1 end
    where limits.minute < excluded.minute or limits.searches < 6
    returning searches into accepted;
  if accepted is null then return jsonb_build_object('limited', true); end if;
  return jsonb_build_object('userId', caller);
end;
$$;
revoke all on function public.media_mcp_claim_search(text) from public, anon, authenticated;
grant execute on function public.media_mcp_claim_search(text) to service_role;
