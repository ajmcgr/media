import { Plug } from "lucide-react";
import { cn } from "@/lib/utils";

export default function McpSidebarLink({ collapsed }: { collapsed: boolean }) {
  return (
    <a
      href="https://trymedia.ai/mcp"
      target="_blank"
      rel="noopener noreferrer"
      aria-label="MCP (opens in a new tab)"
      title={collapsed ? "MCP (opens in a new tab)" : undefined}
      className={cn(
        "flex w-full items-center rounded-lg text-sm text-gray-700 transition-colors hover:bg-gray-100",
        collapsed ? "justify-center p-2" : "gap-2.5 px-3 py-2",
      )}
    >
      <Plug aria-hidden="true" className="h-[18px] w-[18px] text-gray-500" />
      {!collapsed && <span className="font-semibold">MCP</span>}
    </a>
  );
}
