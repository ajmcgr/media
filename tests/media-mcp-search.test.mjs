import { test } from "node:test";
import assert from "node:assert/strict";
import { createMediaMcpHandler } from "../supabase/functions/mcp/server.ts";
import { mcpCreditSearch } from "../supabase/functions/chat/mcp-search.ts";

const token = "media_mcp_" + "a".repeat(43);
const url = "https://example.test/functions/v1/mcp";
const call = (method, params = {}, headers = { authorization: `Bearer ${token}` }, id = 1) =>
  new Request(url, {
    method: "POST",
    headers: { "content-type": "application/json", ...headers },
    body: JSON.stringify({ jsonrpc: "2.0", method, params, id }),
  });
const args = { name: "search_media_contacts", arguments: { query: "climate journalists", limit: 3 } };

test("initializes and advertises the search tool without exposing contact data", async () => {
  const handler = createMediaMcpHandler("", () => assert.fail("Unexpected upstream request"));
  const init = await (await handler(call("initialize", { protocolVersion: "2025-06-18" }, {}))).json();
  assert.equal(init.result.protocolVersion, "2025-06-18");
  const list = await (await handler(call("tools/list", {}, {}))).json();
  assert.equal(list.result.tools[0].name, args.name);
  const realNotification = new Request(url, {
    method: "POST", headers: { "content-type": "application/json" },
    body: JSON.stringify({ jsonrpc: "2.0", method: "notifications/initialized" }),
  });
  assert.equal((await handler(realNotification)).status, 202);
});

test("rejects foreign origins, missing credentials, oversized bodies and caller-supplied user IDs", async () => {
  const handler = createMediaMcpHandler("", () => assert.fail("Unexpected upstream request"));
  assert.equal((await handler(call("initialize", {}, { origin: "https://untrusted.test" }))).status, 403);
  assert.equal((await (await handler(call("tools/call", args, {}))).json()).result.isError, true);
  const spoof = { ...args, arguments: { ...args.arguments, userId: "victim" } };
  assert.equal((await (await handler(call("tools/call", spoof))).json()).error.code, -32602);
  assert.equal((await handler(call("tools/call", { padding: "x".repeat(9000) }))).status, 413);
});

function harness(overrides = {}) {
  const events = [];
  const deps = {
    authorize: async (value) => { assert.equal(value, token); return { userId: "owner" }; },
    remaining: async (id) => { events.push(["balance", id]); return 100; },
    search: async (id, args) => { events.push(["search", id, args]); return { results: [{ name: "Example Reporter" }] }; },
    record: async (id, amount) => { events.push(["record", id, amount]); return 100 - amount; },
    ...overrides,
  };
  const handler = createMediaMcpHandler("https://backend.test", (target, init) => {
    assert.equal(target, "https://backend.test/functions/v1/mcp-search");
    assert.equal(init.headers.authorization, `Bearer ${token}`);
    return mcpCreditSearch(new Request(target, init), token, deps);
  });
  return { handler, events };
}

test("runs search as the resolved owner, records credits, and returns structured results", async () => {
  const { handler, events } = harness();
  const response = await (await handler(call("tools/call", args))).json();
  assert.equal(response.result.structuredContent.results[0].name, "Example Reporter");
  assert.equal(response.result.structuredContent.credits_used, 5);
  assert.deepEqual(events, [
    ["balance", "owner"],
    ["search", "owner", { query: "climate journalists", limit: 3, offset: 0 }],
    ["record", "owner", 5],
  ]);
});

test("revocation, account rate limits, and inadequate credits block upstream search", async () => {
  for (const [overrides, message] of [
    [{ authorize: async () => ({}) }, /expired or revoked/],
    [{ authorize: async () => ({ limited: true }) }, /rate limit/],
    [{ remaining: async () => 4 }, /Not enough/],
    [{ remaining: async () => { throw new Error("database failure"); } }, /temporarily unavailable/],
  ]) {
    const { handler, events } = harness(overrides);
    const { result } = await (await handler(call("tools/call", args))).json();
    assert.equal(result.isError, true);
    assert.match(result.content[0].text, message);
    assert.deepEqual(events, []);
  }
});

test("does not release contacts when usage cannot be recorded", async () => {
  const { handler } = harness({ record: async () => { throw new Error("ledger unavailable"); } });
  const { result } = await (await handler(call("tools/call", args))).json();
  assert.equal(result.isError, true);
  assert.equal(result.structuredContent, undefined);
  assert.doesNotMatch(JSON.stringify(result), /Example Reporter|ledger unavailable/);
});
