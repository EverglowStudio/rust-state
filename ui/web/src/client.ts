import type { Snapshot } from "../../generated/components/search_demo/index.js";
import type { Command, FailureStage, Update } from "./protocol";
import { connect } from "./host";

type Display = { snapshot?: Snapshot; error: string; report: string };
export function createClient() {
  const listeners = new Set<() => void>();
  let current: Display = { error: "", report: "" };
  let closing = false;
  let worker: Worker | undefined;
  let end: (stages?: FailureStage[]) => void;
  const done = new Promise<void>((resolve, reject) => {
    end = (stages = []) => {
      closing = true;
      worker?.terminate();
      worker = undefined;
      if (stages.length) reject(new Error("Search failed during " + stages.join(", ")));
      else resolve();
    };
  });
  const update = (patch: Partial<Display>) => {
    current = { ...current, ...patch };
    for (const listener of listeners) listener();
  };
  const receive = (message: Update) => {
    switch (message.type) {
      case "snapshot": update({ snapshot: message.value }); break;
      case "closed": end(); break;
      case "failed": end(message.stages); break;
      case "rejected": update({ error: "关键词超过 256 字节，请缩短后重试。" }); break;
      case "error": update({ error: "内核运行失败，请刷新。" }); break;
      case "report": {
        const { events, dropped } = message.value;
        update({ report: (events.map(e => e.kind).join(" · ") || "暂无新事件") +
          (dropped ? "，已丢弃 " + dropped + " 条" : "") });
      }
    }
  };
  // Startup and pagehide can finish without a caller awaiting shutdown().
  // Observe failures here and return the original promise to explicit callers.
  void done.catch(() => receive({ type: "error" })).finally(() => listeners.clear());
  const failed = () => end(["transport"]);
  let post: (command: Command) => void;
  if (location.protocol === "search:") {
    const submit = import("../../generated/electron/platform.js").then(module => connect(module, receive));
    void submit.catch(failed);
    post = command => { void submit.then(send => send(command)).catch(failed); };
  } else {
    try {
      worker = new Worker(new URL("./worker.ts", import.meta.url), { type: "module" });
      worker.onerror = event => { event.preventDefault(); failed(); };
      worker.onmessageerror = failed;
      worker.onmessage = ({ data }: MessageEvent<Update>) => receive(data);
    } catch { failed(); }
    post = command => {
      try { worker?.postMessage(command); } catch { failed(); }
    };
  }
  return {
    subscribe(listener: () => void) {
      if (!closing) listeners.add(listener);
      return () => listeners.delete(listener);
    },
    read: () => current,
    send(command: Exclude<Command, { tag: "Shutdown" }>) {
      if (closing) return;
      if (command.tag === "Metrics") update({ report: "" });
      if (current.error) update({ error: "" });
      post(command);
    },
    shutdown() {
      if (!closing) { closing = true; post({ tag: "Shutdown" }); }
      return done;
    },
  };
}
