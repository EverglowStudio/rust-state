export type Intent =
  | { type: "start"; query: string }
  | { type: "metrics"; enabled: boolean }
  | { type: "more" | "reset" | "drain" }
  | { type: "shutdown" };

export interface Snapshot {
  revision: number;
  rows: { id: number; title: string }[];
  pending: boolean;
  more: boolean;
  failed: boolean;
  closed: boolean;
}

export type Update =
  | { type: "snapshot"; value: Snapshot }
  | { type: "report"; events: string[]; dropped: number }
  | { type: "closed" | "rejected" | "error" };
