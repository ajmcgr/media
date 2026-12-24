import { test } from 'node:test';
import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { createConnectionManagementHandler } from '../supabase/functions/mcp-access/connections.ts';

const url = 'https://uavbphkhomblzkjfuaot.supabase.co';
const claims = { sub: 'user-1', role: 'authenticated', exp: Math.floor(Date.now() / 1000) + 300 };
const bearer = `a.${Buffer.from(JSON.stringify(claims)).toString('base64url')}.c`;
const req = (body, token = bearer) => new Request('https://example.test', {
  method: 'POST', headers: { authorization: `Bearer ${token}`, 'content-type': 'application/json' }, body: JSON.stringify(body),
});

test('rejects an absent or invalid session', async () => {
  const handler = createConnectionManagementHandler(url, 'anon', async () => new Response('', { status: 401 }));
  assert.equal((await handler(req({ action: 'list' }, 'invalid'))).status, 401);
});

test('returns a token once and sends only its hash to the database', async () => {
  let saved;
  const handler = createConnectionManagementHandler(url, 'anon', async (target, options) => {
    if (target.endsWith('/auth/v1/user')) return Response.json({ id: 'user-1' });
    saved = JSON.parse(options.body);
    return Response.json({ id: 'connection-1', name: 'Test' });
  });
  const response = await handler(req({ action: 'create', name: 'Test' }));
  const body = await response.json();
  assert.equal(response.status, 200);
  assert.match(body.token, /^media_mcp_[A-Za-z0-9_-]{43}$/);
  assert.equal(saved.p_hash, createHash('sha256').update(body.token).digest('hex'));
  assert.ok(!JSON.stringify(saved).includes(body.token));
  assert.equal(response.headers.get('cache-control'), 'no-store');
});

test('rejects oversized requests', async () => {
  const handler = createConnectionManagementHandler(url, 'anon', async () => Response.json({ id: 'user-1' }));
  assert.equal((await handler(req({ action: 'create', name: 'x'.repeat(3000) }))).status, 400);
});

test('rejects requests configured for another Supabase project', async () => {
  const handler = createConnectionManagementHandler('https://other.example', 'anon');
  assert.equal((await handler(req({ action: 'list' }))).status, 503);
});
