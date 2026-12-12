import type { Intent, Snapshot, Update } from "./protocol";

type Display = { snapshot?: Snapshot; error: string; report: string };
export function createClient() {
  const worker = new Worker(new URL("./worker.ts", import.meta.url), { type: "module" });
  const listeners = new Set<() => void>();
  let current: Display = { error: "", report: "" };
  let closing = false;
  let finish: () => void;
  const done = new Promise<void>(resolve => { finish = resolve; });
  const end = () => { closing = true; worker.terminate(); finish(); };
  const update = (patch: Partial<Display>) => {
    current = { ...current, ...patch };
    for (const listener of listeners) listener();
  };
  worker.onerror = () => { update({ error: "内核启动失败，请刷新。" }); end(); };
  worker.onmessage = ({ data }: MessageEvent<Update>) => {
    switch (data.type) {
      case "snapshot": update({ snapshot: data.value }); break;
      case "closed": end(); break;
      case "rejected": update({ error: "请求未入队，请缩短关键词或稍后重试。" }); break;
      case "error": update({ error: "内核运行失败，请刷新。" }); end(); break;
      case "report":
        update({ report: (data.events.join(" · ") || "暂无新事件") +
          (data.dropped ? "，已丢弃 " + data.dropped + " 条" : "") });
        break;
    }
  };
  return {
    subscribe(listener: () => void) {
      listeners.add(listener);
      return () => listeners.delete(listener);
    },
    read: () => current,
    send(intent: Exclude<Intent, { type: "shutdown" }>) {
      if (closing) return;
      if (intent.type === "metrics") update({ report: "" });
      if (current.error) update({ error: "" });
      worker.postMessage(intent);
    },
    shutdown() {
      if (!closing) {
        closing = true;
        worker.postMessage({ type: "shutdown" });
      }
      return done;
    },
  };
}
