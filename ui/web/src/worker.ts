import init, { WebSession } from "./generated/search_demo";
import type { Intent, Update } from "./protocol";

const emit = (update: Update) => postMessage(update);
const ready = init().then(() => new WebSession());
const pump = ready.then(async (owner) => {
  for (;;) {
    const json = await owner.next_json();
    if (json === undefined) return;
    emit({ type: "snapshot", value: JSON.parse(json) });
  }
});
const failed = () => emit({ type: "error" });
void pump.catch(failed);

let closing = false;
self.onmessage = async ({ data }: MessageEvent<Intent>) => {
  if (closing) return;
  closing = data.type === "shutdown";
  try {
    const owner = await ready;
    switch (data.type) {
      case "start": if (!owner.start(data.query)) emit({ type: "rejected" }); break;
      case "more": if (!owner.more()) emit({ type: "rejected" }); break;
      case "reset": if (!owner.reset()) emit({ type: "rejected" }); break;
      case "metrics": owner.enable_metrics(data.enabled); break;
      case "drain": emit({ type: "report", ...JSON.parse(owner.drain_metrics()) }); break;
      case "shutdown":
        await owner.shutdown();
        await pump;
        owner.free();
        emit({ type: "closed" });
    }
  } catch { failed(); }
};
