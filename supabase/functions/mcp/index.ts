import { createMediaMcpHandler } from "./server.ts";

Deno.serve(createMediaMcpHandler(Deno.env.get("SUPABASE_URL") ?? ""));
