import { MCP_TOKEN, tokenHash } from "../_shared/media-mcp.ts";

const MEDIA_PROJECT = "https://uavbphkhomblzkjfuaot.supabase.co";
export function createConnectionManagementHandler(url: string, anonKey: string, request: typeof fetch = fetch) {
  const headers = {
    'Access-Control-Allow-Origin': '*', 'Access-Control-Allow-Methods': 'POST, OPTIONS',
    'Access-Control-Allow-Headers': 'authorization, apikey, content-type, x-client-info',
    'Content-Type': 'application/json', 'Cache-Control': 'no-store', 'X-Content-Type-Options': 'nosniff',
  };
  const json = (status: number, data: unknown) => new Response(JSON.stringify(data), { status, headers });
  return async (req: Request) => {
    if (req.method === 'OPTIONS') return new Response(null, { status: 204, headers });
    if (req.method !== 'POST') return json(405, { error: 'Use POST' });
    if (url !== MEDIA_PROJECT || !anonKey) return json(503, { error: 'Connection management unavailable' });
    const bearer = req.headers.get('authorization')?.match(/^Bearer ([A-Za-z0-9_.-]{1,16000})$/)?.[1];
    if (!bearer || MCP_TOKEN.test(bearer)) return json(401, { error: 'Sign in to Media first' });
    try {
      let claims;
      try { claims = JSON.parse(atob(bearer.split('.')[1].replace(/-/g, '+').replace(/_/g, '/'))); }
      catch { return json(401, { error: 'Sign in to Media first' }); }
      if (claims.role !== 'authenticated' || claims.client_id || claims.is_anonymous || typeof claims.exp !== 'number' || claims.exp * 1000 <= Date.now()) return json(401, { error: 'Sign in to Media first' });
      const authHeaders = { apikey: anonKey, Authorization: `Bearer ${bearer}`, 'Content-Type': 'application/json' };
      const userResponse = await request(`${url}/auth/v1/user`, { headers: authHeaders, signal: AbortSignal.timeout(8000) });
      if (!userResponse.ok) return json(401, { error: 'Your Media session expired. Sign in again.' });
      const user = await userResponse.json();
      if (!user.id || user.id !== claims.sub || user.is_anonymous) return json(401, { error: 'Sign in to Media first' });
      if (!req.headers.get('content-type')?.includes('application/json') || Number(req.headers.get('content-length') || 0) > 2048) return json(400, { error: 'Invalid request' });
      const reader = req.body?.getReader();
      const chunks: Uint8Array[] = []; let size = 0;
      if (reader) while (true) {
        const {done,value} = await reader.read(); if (done) break;
        size += value.byteLength;
        if (size > 2048) { await reader.cancel(); return json(400, { error: 'Invalid request' }); }
        chunks.push(value);
      }
      const bytes = new Uint8Array(size); let offset = 0;
      for (const chunk of chunks) { bytes.set(chunk,offset); offset += chunk.length; }
      let body;
      try { body = JSON.parse(new TextDecoder().decode(bytes)); }
      catch { return json(400, { error: 'Invalid request' }); }
      if (!body || typeof body !== 'object' || Array.isArray(body) || Object.keys(body).some(k => !['action', 'name', 'id'].includes(k)) || !['create', 'list', 'revoke'].includes(body.action)) return json(400, { error: 'Invalid request' });
      if (body.action === 'create' && (typeof body.name !== 'string' || body.name.trim().length < 1 || body.name.trim().length > 80)) return json(400, { error: 'Choose a connection name (1-80 characters)' });
      if (body.action === 'revoke' && !/^[0-9a-f-]{36}$/i.test(body.id || '')) return json(400, { error: 'Invalid connection' });
      const token = body.action === 'create' ? 'media_mcp_' + btoa(String.fromCharCode(...crypto.getRandomValues(new Uint8Array(32)))).replace(/\+/g, '-').replace(/\//g, '_').replace(/=+$/, '') : null;
      const response = await request(`${url}/rest/v1/rpc/media_mcp_manage_connection`, {
        method: 'POST', headers: authHeaders,
        body: JSON.stringify({ p_action: body.action, p_name: body.name || null, p_hash: token ? await tokenHash(token) : null, p_id: body.id || null }),
        signal: AbortSignal.timeout(8000),
      });
      const data = await response.json();
      if (!response.ok) return json(response.status === 401 || response.status === 403 ? 401 : 400, { error: data.code === '22023' ? 'Connection limit reached or invalid details. Revoke an old connection and try again.' : 'Could not manage this connection. Please sign in again or retry.' });
      return json(200, token ? { connection: data, token } : { connections: body.action === 'list' ? data : undefined, revoked: body.action === 'revoke' ? data.revoked === true : undefined });
    } catch { return json(503, { error: 'Connection management unavailable. Please try again.' }); }
  };
}
