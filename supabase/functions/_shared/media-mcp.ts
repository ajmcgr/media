export const MCP_TOKEN = /^media_mcp_[A-Za-z0-9_-]{43}$/;

export async function tokenHash(token: string) {
  const bytes = await crypto.subtle.digest("SHA-256", new TextEncoder().encode(token));
  return Array.from(new Uint8Array(bytes), (byte) => byte.toString(16).padStart(2, "0")).join("");
}

export function isObject(value: unknown): value is Record<string, unknown> {
  return value !== null && typeof value === "object" && !Array.isArray(value);
}

export function searchArgs(value: unknown) {
  if (!isObject(value) || Object.keys(value).some((key) => !["query", "limit", "offset"].includes(key))) return null;
  const query = typeof value.query === "string" ? value.query.trim() : "";
  const { limit = 10, offset = 0 } = value;
  if (!query || query.length > 500 || typeof limit !== "number" || !Number.isInteger(limit) || limit < 1 || limit > 20 ||
    typeof offset !== "number" || !Number.isInteger(offset) || offset < 0 || offset > 100) return null;
  return { query, limit, offset };
}

export async function readMcpBody(req: Request): Promise<unknown> {
  if (req.headers.get("content-type")?.split(";")[0].trim().toLowerCase() !== "application/json") {
    throw new Response(null, { status: 415 });
  }
  const maxBytes = 8192;
  if (Number(req.headers.get("content-length")) > maxBytes) throw new Response(null, { status: 413 });
  const reader = req.body?.getReader();
  const decoder = new TextDecoder();
  let body = "";
  let size = 0;
  if (reader) {
    while (true) {
      const { done, value } = await reader.read();
      if (done) break;
      size += value.byteLength;
      if (size > maxBytes) {
        await reader.cancel().catch(() => {});
        throw new Response(null, { status: 413 });
      }
      body += decoder.decode(value, { stream: true });
    }
  }
  return JSON.parse(body + decoder.decode());
}
