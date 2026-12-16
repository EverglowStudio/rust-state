const { app, BrowserWindow, net, protocol } = require("electron");
const { join } = require("node:path");
const { pathToFileURL } = require("node:url");

// Only local assets can reach the generated N-API preload.
protocol.registerSchemesAsPrivileged([{
  scheme: "search", privileges: { standard: true, secure: true, supportFetchAPI: true, corsEnabled: true }
}]);
let window;
app.whenReady().then(async () => {
  protocol.handle("search", request => {
    const { hostname, pathname } = new URL(request.url);
    if (hostname !== "local" || !/^\/(index\.html|assets\/[\w.-]+\.(js|css))$/.test(pathname)) {
      return new Response(null, { status: 404 });
    }
    return net.fetch(pathToFileURL(join(__dirname, "../web/dist", pathname)).href);
  });
  window = new BrowserWindow({
    width: 880, height: 760, show: !process.env.SEARCH_SMOKE,
    // The generated preload needs Node to load the native addon.
    webPreferences: {
      preload: join(__dirname, "../generated/electron/preload.cjs"),
      sandbox: false, contextIsolation: true, nodeIntegration: false
    }
  });
  window.webContents.setWindowOpenHandler(() => ({ action: "deny" }));
  window.webContents.on("will-navigate", event => event.preventDefault());
  let closing = false;
  window.on("close", async event => {
    event.preventDefault();
    if (closing) return;
    closing = true;
    try { await window.webContents.executeJavaScript("window.shutdownSearch()"); }
    catch { console.error("Search shutdown failed."); }
    finally { if (!window.isDestroyed()) window.destroy(); }
  });
  await window.loadURL("search://local/index.html");
});
app.on("window-all-closed", () => app.quit());
