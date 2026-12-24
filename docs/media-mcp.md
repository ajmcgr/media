# Media MCP beta

Setup: `https://trymedia.ai/mcp`. Users sign in to Media and create a
connection explicitly. Use a Streamable HTTP client with custom Bearer headers.
The connection is not an OAuth login or a Supabase session. The token is
displayed once, is stored only as a hash, expires after 30 days and can be
revoked from the setup page.

The only tool, `search_media_contacts`, accepts a plain-English `query`,
`limit` (1-20) and `offset` (0-100). It uses the existing hybrid search and
plan limits and records usage against the connection owner's Media credit
ledger. It uses the same query-length charge as direct search, with a minimum
of one credit. Insufficient balance or a failed usage write prevents contact
results from being returned. The beta does not expose email addresses, profile
bios, debug data, Inbox, list mutations or billing actions. Tool discovery is
public, but every search requires a valid token. There is a six-search-per-minute
limit per account across connections.

## Release order

1. Apply `20261224093106_media_mcp_connections.sql` to the Media Supabase
   project. Never apply it to Launch.
2. Deploy `mcp-search`, `mcp-access` and `mcp` from the CLI with their relative
   imports, using the checked-in gateway configuration. This leaves the live
   browser `chat` deployment untouched. MCP search accepts opaque connection
   credentials, not Supabase JWTs.
3. Set up and verify the Media custom domain before setting
   `VITE_MEDIA_MCP_URL=https://mcp.trymedia.ai/functions/v1/mcp` for the frontend.
   If unset, the setup page shows the existing Media Supabase project URL.
   Do not change Media's primary Supabase Auth URL or OAuth callbacks for
   the bearer-only MCP beta.
4. Publish the frontend. Smoke-test both a regular browser search and a
   separate MCP connection: create, initialize, list tools, search, verify
   usage, revoke, then verify another search fails. Confirm exhausted-credit
   behavior using a test account, not a customer account.

Local handler tests: `node --test tests/media-mcp-*.test.mjs`.
