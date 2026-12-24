import { handleChatRequest } from "./search.ts";

export { isValidRow, matchesSpecificSubjectCoverage, parseSearchIntent, strictFilterDiagnostics } from "./search.ts";
export type { Row } from "./search.ts";

if (Deno.env.get("DENO_TESTING") !== "true") Deno.serve(handleChatRequest);
