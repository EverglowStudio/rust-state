const { app, BrowserWindow, net, protocol } = require("electron");
const { join } = require("node:path");
const { pathToFileURL } = require("node:url");

// A secure, standard origin lets the same Worker and Wasm bundle run offline.
protocol.registerSchemesAsPrivileged([{
  scheme: "search", privileges: { standard: true, secure: true, supportFetchAPI: true, corsEnabled: true }
}]);
let window;
app.whenReady().then(async () => {
  protocol.handle("search", request => {
    const { hostname, pathname } = new URL(request.url);
    if (hostname !== "local" || !/^\/(index\.html|assets\/[\w.-]+\.(js|wasm|css))$/.test(pathname)) {
      return new Response(null, { status: 404 });
    }
    return net.fetch(pathToFileURL(join(__dirname, "../web/dist", pathname)).href);
  });
  window = new BrowserWindow({
    width: 880, height: 760, show: !process.env.SEARCH_SMOKE,
    webPreferences: { sandbox: true, contextIsolation: true, nodeIntegration: false }
  });
  window.webContents.setWindowOpenHandler(() => ({ action: "deny" }));
  window.webContents.on("will-navigate", event => event.preventDefault());
  let closed = false;
  window.on("close", event => {
    if (closed) return;
    event.preventDefault();
    window.webContents.executeJavaScript("window.shutdownSearch?.()").finally(() => {
      closed = true;
      window.destroy();
    });
  });
  await window.loadURL("search://local/index.html");
});
app.on("window-all-closed", () => app.quit());
