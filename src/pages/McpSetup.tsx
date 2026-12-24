import { useEffect, useState } from "react";
import { Helmet } from "react-helmet-async";
import { Link } from "react-router-dom";
import Layout from "@/components/Layout";
import { Button } from "@/components/ui/button";
import { Input } from "@/components/ui/input";
import { Label } from "@/components/ui/label";
import { useAuth } from "@/contexts/AuthContext";
import { supabase } from "@/integrations/supabase/client";

const endpoint = import.meta.env.VITE_MEDIA_MCP_URL || "https://uavbphkhomblzkjfuaot.supabase.co/functions/v1/mcp";

type Connection = { id: string; name: string; expires_at: string; revoked_at: string | null };
type Access = { connections?: Connection[]; connection?: Connection; token?: string; revoked?: boolean };

async function access(body: Record<string, string>) {
  const { data, error } = await supabase.functions.invoke<Access>("mcp-access", { body });
  if (error || !data) {
    const context = error?.context;
    const message = context instanceof Response ? (await context.json().catch(() => null))?.error : null;
    throw new Error(typeof message === "string" ? message : "Could not manage your Media connections. Try again.");
  }
  return data;
}

function Connections() {
  const [rows, setRows] = useState<Connection[]>([]);
  const [name, setName] = useState("");
  const [consent, setConsent] = useState(false);
  const [busy, setBusy] = useState(true);
  const [error, setError] = useState("");
  const [status, setStatus] = useState("");
  const [fresh, setFresh] = useState<{ id: string; token: string } | null>(null);

  useEffect(() => {
    let active = true;
    access({ action: "list" })
      .then((data) => { if (active) setRows(data.connections ?? []); })
      .catch((err: Error) => { if (active) setError(err.message); })
      .finally(() => { if (active) setBusy(false); });
    return () => { active = false; };
  }, []);

  async function run(action: "create" | "revoke" | "list", id?: string) {
    setBusy(true);
    setError("");
    setStatus("");
    try {
      const data = await access(action === "create" ? { action, name: name.trim() } : id ? { action, id } : { action });
      if (action === "create" && data.connection && data.token) {
        setRows((prior) => [data.connection!, ...prior]);
        setFresh({ id: data.connection.id, token: data.token });
        setName("");
        setConsent(false);
        setStatus("Connection created. Copy its configuration before leaving this page.");
      } else if (action === "revoke" && data.revoked) {
        setRows((prior) => prior.map((row) => row.id === id ? { ...row, revoked_at: new Date().toISOString() } : row));
        setFresh((prior) => prior?.id === id ? null : prior);
        setStatus("Connection revoked.");
      } else if (action === "list" && data.connections) {
        setRows(data.connections);
        setFresh((prior) => prior && data.connections!.some((row) => row.id === prior.id && isActive(row)) ? prior : null);
      } else {
        throw new Error("Media could not confirm that change. Refresh the connection list before retrying.");
      }
    } catch (err) {
      setError(err instanceof Error ? err.message : "Something went wrong.");
    } finally {
      setBusy(false);
    }
  }

  const config = fresh ? JSON.stringify({
    mcpServers: { media: { type: "http", url: endpoint, headers: { Authorization: `Bearer ${fresh.token}` } } },
  }, null, 2) : "";

  return (
    <section aria-labelledby="connections" className="space-y-5 rounded-xl border bg-card p-5 sm:p-7">
      <div>
        <h2 id="connections" className="text-xl font-semibold">Your connections</h2>
        <p className="mt-1 text-sm text-muted-foreground">Each token expires after 30 days. You can revoke it sooner here.</p>
      </div>
      {error && <p role="alert" className="text-sm text-destructive">{error}</p>}
      {busy && <p role="status" className="text-sm text-muted-foreground">Working on your connections...</p>}
      {status && <p role="status" className="text-sm">{status}</p>}
      <form className="space-y-4" onSubmit={(event) => {
        event.preventDefault();
        if (!busy && consent && name.trim()) void run("create");
      }}>
        <div className="space-y-2">
          <Label htmlFor="connection-name">Connection name</Label>
          <Input id="connection-name" value={name} onChange={(event) => setName(event.target.value)} maxLength={80} placeholder="e.g. Cursor on my laptop" required />
        </div>
        <label className="flex items-start gap-2 text-sm">
          <input type="checkbox" className="mt-1" checked={consent} onChange={(event) => setConsent(event.target.checked)} />
          <span>Allow this client to search for journalists and creators using my Media search credits.</span>
        </label>
        <Button disabled={busy || !consent || !name.trim()}>Create connection</Button>
      </form>
      {fresh && (
        <div className="space-y-3 rounded-lg border bg-muted/40 p-4">
          <p className="text-sm font-semibold">Private client configuration</p>
          <p className="text-sm text-muted-foreground">This token is shown only once. Put it in a private client configuration, not in chat or source control.</p>
          <pre aria-label="Client configuration" tabIndex={0} className="overflow-x-auto rounded bg-background p-3 text-xs">{config}</pre>
          <div className="flex flex-wrap gap-2">
            <Button type="button" variant="outline" onClick={async () => {
              try { await navigator.clipboard.writeText(config); setStatus("Configuration copied."); }
              catch { setError("Copy is unavailable. Select and copy the configuration manually."); }
            }}>Copy configuration</Button>
            <Button type="button" variant="ghost" onClick={() => setFresh(null)}>Hide token</Button>
          </div>
        </div>
      )}
      <div className="space-y-3 border-t pt-5">
        <Button type="button" variant="outline" size="sm" disabled={busy} onClick={() => void run("list")}>Refresh connections</Button>
        {!rows.length && !busy && !error && <p className="text-sm text-muted-foreground">No connections yet.</p>}
        <ul className="divide-y">
          {rows.map((row) => (
            <li key={row.id} className="flex flex-wrap items-center justify-between gap-3 py-3">
              <div className="min-w-0">
                <p className="break-words text-sm font-medium">{row.name}</p>
                <p className="text-xs text-muted-foreground">{row.revoked_at ? "Revoked" : isActive(row)
                  ? `Expires ${new Date(row.expires_at).toLocaleDateString()}` : "Expired"}</p>
              </div>
              {isActive(row) && <Button disabled={busy} type="button" variant="outline" size="sm" onClick={() => void run("revoke", row.id)}>Revoke</Button>}
            </li>
          ))}
        </ul>
      </div>
    </section>
  );
}

function isActive(row: Connection) {
  return !row.revoked_at && Date.parse(row.expires_at) > Date.now();
}

export default function McpSetup() {
  const { user, loading } = useAuth();
  return (
    <Layout>
      <Helmet><title>Media MCP Setup | Media AI</title><meta name="description" content="Connect a compatible MCP client to search for journalists and creators with your Media account." /></Helmet>
      <main className="mx-auto max-w-3xl space-y-8 px-5 py-12 sm:px-8 sm:py-16">
        <header className="space-y-3">
          <p className="text-xs font-semibold uppercase tracking-widest text-primary">Media integrations</p>
          <h1 className="text-4xl font-semibold tracking-tight">Media MCP</h1>
          <p className="text-muted-foreground">Search for journalists and creators from your AI client using your Media account. MCP doesn’t send emails, change saved lists, or return contact email addresses.</p>
        </header>
        <section aria-labelledby="setup" className="space-y-3">
          <h2 id="setup" className="text-xl font-semibold">Connect your client</h2>
          <ol className="list-decimal space-y-2 pl-5 text-sm text-muted-foreground">
            <li>Sign in and create a connection below.</li>
            <li>Use a client that supports Streamable HTTP and custom authorization headers, such as Cursor or Claude Code. Add the endpoint and use the generated Bearer token. This beta does not support automatic OAuth setup.</li>
            <li>Try asking for journalists covering climate tech in London. Each search uses your existing Media credits.</li>
          </ol>
          <p className="break-all rounded-lg bg-muted p-3 font-mono text-xs">{endpoint}</p>
        </section>
        {loading ? <p role="status">Checking your Media session...</p> : user
          ? <Connections key={user.id} />
          : <Button asChild><Link to="/login?next=%2Fmcp">Sign in to create a connection</Link></Button>}
      </main>
    </Layout>
  );
}
