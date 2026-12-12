import { chromium, _electron as electron } from "playwright";
import { createServer, preview } from "vite";
import { resolve } from "node:path";
import assert from "node:assert/strict";

async function exercise(page, label) {
  page.setDefaultTimeout(7000);
  page.on("pageerror", error => console.error(error));
  const button = name => page.getByRole("button", { name, exact: true });
  assert.equal(await page.evaluate(() => !!window.__uniffiBackend), label === "Electron");
  await page.getByLabel("本地打点").check();
  await button("搜索").click();
  for (const n of [19, 39, 44]) {
    if (n > 19) await button("加载更多").click();
    await page.getByText("共 " + n + " 条", { exact: true }).waitFor();
    assert.equal(await page.getByRole("listitem").count(), n);
  }
  assert.equal(await page.getByText("Rust 20", { exact: true }).count(), 0);
  await button("读取并清空").click();
  await page.getByText("SearchStarted · PageNonempty · MoreStarted · PageNonempty · MoreStarted · PageNonempty", { exact: true }).waitFor();
  await button("读取并清空").click();
  await page.getByText("暂无新事件", { exact: true }).waitFor();
  await page.getByLabel("关键词").fill("界".repeat(100));
  await button("搜索").click();
  await page.getByText("关键词超过 256 字节，请缩短后重试。", { exact: true }).waitFor();
  assert.equal(await page.getByRole("listitem").count(), 44);
  await button("清空").click();
  await page.getByRole("listitem").first().waitFor({ state: "detached" });
  await page.getByLabel("关键词").fill("rust 45");
  await button("搜索").click();
  await page.getByText("共 1 条", { exact: true }).waitFor();
  await page.getByText("Rust 45", { exact: true }).waitFor();
  await page.getByLabel("关键词").fill("   ");
  await button("搜索").click();
  await page.getByText("共 0 条", { exact: true }).waitFor();
  await button("读取并清空").click();
  await page.getByText("SearchStarted · PageNonempty", { exact: true }).waitFor();
  await page.evaluate(() => window.shutdownSearch());
  console.log(label + " pages [19, 39, 44], metrics, validation, reset, single match, shutdown OK");
}

if (process.env.ELECTRON_PATH) {
  const app = await electron.launch({
    executablePath: process.env.ELECTRON_PATH,
    args: [resolve("../electron/main.cjs")],
    env: { ...process.env, SEARCH_SMOKE: "1" }
  });
  try { await exercise(await app.firstWindow(), "Electron"); }
  finally { await app.close(); }
} else {
  const browser = await chromium.launch();
  const local = { host: "127.0.0.1", port: 0 };
  try {
    for (const mode of ["development", "preview"]) {
      const server = mode === "development"
        ? await (await createServer({ server: local })).listen()
        : await preview({ preview: local });
      const page = await browser.newPage();
      try {
        await page.goto(server.resolvedUrls.local[0]);
        await exercise(page, "Chromium " + mode);
      } finally {
        await page.close();
        await server.close();
      }
    }
  } finally {
    await browser.close();
  }
}
