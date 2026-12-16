import type { Session } from "../../generated/components/search_demo/index.js";
import type { Command, FailureStage, Update } from "./protocol";

type Platform = Pick<typeof import("../../generated/browser/platform.js"), "search_demo" | "close">;

// Used in a DedicatedWorker on Web and in the isolated renderer on Electron.
export function connect(platform: Platform, emit: (message: Update) => void) {
  let owner: Session | undefined;
  let pump: Promise<void> | undefined;
  let closing = false;
  const failures: FailureStage[] = [];

  async function observe(owner: Session) {
    for await (const value of owner.updates()) emit({ type: "snapshot", value });
  }
  async function start() {
    owner = await platform.search_demo.Session.open();
    pump = observe(owner).catch(() => stop("updates"));
  }
  function stop(stage: FailureStage) {
    failures.push(stage);
    submit({ tag: "Shutdown" });
  }

  async function handle(command: Command) {
    if (command.tag === "Shutdown") {
      // UniFFI closes the stream and releases the owner. Join the JS reader
      // even when shutdown rejects, before disposing the shared runtime.
      try { await owner?.shutdown(); } catch { failures.push("shutdown"); }
      await pump;
      try { await platform.close(); } catch { failures.push("platform"); }
      emit(failures.length ? { type: "failed", stages: failures } : { type: "closed" });
      return;
    }
    if (!owner || failures.length) return;
    switch (command.tag) {
      case "Metrics": owner.enableMetrics(command.enabled); break;
      case "Drain": emit({ type: "report", value: owner.drainMetrics() }); break;
      default:
        try { await owner.dispatch(command); }
        catch (error) {
          if (error instanceof platform.search_demo.SessionError && error.variant === "QueryTooLong") {
            emit({ type: "rejected" });
          } else { throw error; }
        }
    }
  }

  // Keep clicks, consent changes and shutdown in submission order.
  let queue = start().catch(() => stop("open"));
  function submit(command: Command) {
    if (closing) return;
    closing = command.tag === "Shutdown";
    queue = queue.then(() => handle(command)).catch(() => emit({ type: "error" }));
  }
  return submit;
}
