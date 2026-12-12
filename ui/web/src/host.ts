import type { Command, Update } from "./protocol";

type Platform = Pick<typeof import("../../generated/browser/platform.js"), "search_demo" | "releaseReference" | "close">;

// Used in a DedicatedWorker on Web and in the isolated renderer on Electron.
export function connect(platform: Platform, emit: (message: Update) => void) {
  const open = platform.search_demo.Session.open();
  const pump = open.then(async owner => {
    for await (const value of owner.updates()) emit({ type: "snapshot", value });
  });
  const failed = (error: unknown) => {
    console.error(error);
    emit({ type: "error" });
  };
  void pump.catch(failed);

  async function handle(command: Command) {
    if (command.tag === "Shutdown") {
      try {
        const owner = await open;
        try {
          await owner.shutdown();
          await pump;
        } finally {
          platform.releaseReference(owner);
        }
      } finally {
        try { await platform.close(); } finally { emit({ type: "closed" }); }
      }
      return;
    }
    const owner = await open;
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
  let queue = Promise.resolve();
  return (command: Command) => { queue = queue.then(() => handle(command)).catch(failed); };
}
