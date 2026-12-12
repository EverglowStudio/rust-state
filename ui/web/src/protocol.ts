import type { Intent, Report, Snapshot } from "../../generated/components/search_demo/index.js";

// Only local transport controls live here. All business payloads come from UniFFI.
export type Command = Intent | { tag: "Metrics"; enabled: boolean } | { tag: "Drain" } | { tag: "Shutdown" };
export type Update =
  | { type: "snapshot"; value: Snapshot }
  | { type: "report"; value: Report }
  | { type: "closed" | "rejected" | "error" };
