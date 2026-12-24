import { readMcpBody, searchArgs } from "../_shared/media-mcp.ts";

type SearchArgs = NonNullable<ReturnType<typeof searchArgs>>;
type Dependencies = {
  authorize: (token: string) => Promise<{ userId?: string; limited?: boolean }>;
  remaining: (userId: string) => Promise<number>;
  search: (userId: string, args: SearchArgs) => Promise<Record<string, unknown>>;
  record: (userId: string, credits: number) => Promise<number>;
};

const headers = { "Cache-Control": "no-store", "Content-Type": "application/json" };

export async function mcpCreditSearch(req: Request, token: string, deps: Dependencies): Promise<Response> {
  const reply = (status: number, error: string) => Response.json({ error }, { status, headers });
  if (req.method !== "POST") return reply(405, "Use POST");
  let args;
  try {
    args = searchArgs(await readMcpBody(req));
  } catch (error) {
    return reply(error instanceof Response ? error.status : 400, "Invalid search request");
  }
  if (!args) return reply(400, "Invalid search arguments");

  try {
    const { userId, limited } = await deps.authorize(token);
    if (limited) return reply(429, "Search rate limit reached");
    if (!userId) return reply(401, "Connection expired, revoked, or invalid");
    // Match the existing direct-search fallback charge.
    const credits = Math.max(1, Math.ceil(args.query.length / 4));
    const remaining = await deps.remaining(userId);
    if (!Number.isFinite(remaining)) return reply(503, "Search balance unavailable");
    if (remaining < credits) return reply(402, "Not enough Media search credits");
    const results = await deps.search(userId, args);
    const after = await deps.record(userId, credits);
    if (!Number.isFinite(after)) return reply(503, "Search usage could not be recorded");
    return Response.json({ ...results, credits_used: credits, credits_remaining: after }, { headers });
  } catch {
    return reply(503, "Media search temporarily unavailable");
  }
}
