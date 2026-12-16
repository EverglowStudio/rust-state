import { expect, test } from "bun:test";
import { createClient } from "./src/client";
import { connect } from "./src/host";

// Run both sides of the worker protocol in process, without generated bindings.
function launch(Session, close, events) {
  const { Worker } = globalThis;
  globalThis.location = { protocol: "https:" };
  globalThis.Worker = class {
    postMessage = connect({ search_demo: { Session }, close }, data => this.onmessage({ data }));
    terminate() { events.push("worker"); }
  };
  try { return createClient(); }
  finally { globalThis.Worker = Worker; delete globalThis.location; }
}

test("failed shutdown joins the reader before closing the platform and rejecting", async () => {
  const events = [];
  const reading = Promise.withResolvers();
  const stopping = Promise.withResolvers();
  const release = Promise.withResolvers();
  const owner = {
    async *updates() {
      yield { revision: 1n };
      reading.resolve();
      try { await stopping.promise; }
      finally {
        await release.promise;
        events.push("reader");
      }
    },
    async shutdown() {
      stopping.resolve();
      throw new Error("private query");
    },
  };
  const client = launch({ open: async () => owner }, async () => {
    events.push("platform");
    throw new Error("private host details");
  }, events);
  await reading.promise;
  expect(client.read().snapshot.revision).toBe(1n);
  const done = client.shutdown();
  expect(client.shutdown()).toBe(done);
  await stopping.promise;
  release.resolve();
  await expect(done).rejects.toThrow(/^Search failed during shutdown, platform$/);
  expect(events).toEqual(["reader", "platform", "worker"]);
  expect(client.shutdown()).toBe(done);
});

test("startup failure releases the platform before a caller requests shutdown", async () => {
  const events = [];
  const failed = Promise.withResolvers();
  const client = launch({ open() { throw new Error("private details"); } },
    async () => { events.push("platform"); }, events);
  client.subscribe(() => failed.resolve(client.read().error));
  expect(await failed.promise).toBe("内核运行失败，请刷新。");
  expect(events).toEqual(["platform", "worker"]);
  await expect(client.shutdown()).rejects.toThrow(/^Search failed during open$/);
});
