// Two screens borrowing one session through the generated Node binding.
import assert from "node:assert/strict";
import * as platform from "../generated/node/platform.js";

async function sharedSearch(owner) {
  const list = owner.updates();
  const detail = owner.updates();
  const first = (await list.next()).value;
  assert.equal(first.revision, 0n);
  assert.deepEqual((await detail.next()).value, first);

  // The list leaves while it is waiting for its next frame.
  const pending = assert.rejects(list.next(), { errorName: "UniffiCancelled" });
  await list.cancel();
  await pending;

  // The other page can still issue commands and observe the result.
  await owner.dispatch({ tag: "Start", query: "rust" });
  for await (const frame of detail) {
    if (!frame.view.pending) return frame.view.rows.length;
  }
  throw new Error("The subscription ended before the search completed");
}

try {
  const owner = await platform.search_demo.Session.open();
  try {
    owner.enableMetrics(true);
    assert.equal(await sharedSearch(owner), 19);
    assert.deepEqual(owner.drainMetrics().events.map(e => e.kind), ["SearchStarted", "PageNonempty"]);
    assert.deepEqual(owner.drainMetrics().events, []);
  } finally {
    await owner.shutdown();
  }
} finally {
  await platform.close();
}
console.log("Shared session: cancelled one reader, kept 19 results, drained two metrics once");
