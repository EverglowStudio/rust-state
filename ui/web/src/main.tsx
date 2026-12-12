import { useState, useSyncExternalStore } from "react";
import { createRoot } from "react-dom/client";
import { createClient } from "./client";
import "./style.css";

declare global {
  interface Window { shutdownSearch: () => Promise<void> }
}

const client = createClient();
const { send } = client;
window.shutdownSearch = client.shutdown;
window.addEventListener("pagehide", (event) => {
  if (!event.persisted) void client.shutdown();
});

function SearchPanel() {
  const [query, setQuery] = useState("rust");
  const [enabled, setEnabled] = useState(false);
  const { snapshot, error, report } = useSyncExternalStore(client.subscribe, client.read);

  return <main>
    <header><strong>RUST / SEARCH</strong><span>{snapshot ? "快照 " + snapshot.revision : "连接中"}</span></header>
    <h1>搜索目录</h1>
    <p>在 45 条模拟记录中搜索。第 20 条已删除，索引仍保留它的位置。</p>
    <form onSubmit={(event) => {
      event.preventDefault(); send({ type: "start", query });
    }}>
      <input aria-label="关键词" value={query} onChange={e => setQuery(e.target.value)} />
      <button disabled={!snapshot || snapshot.closed}>搜索</button>
      <button className="quiet" type="button" onClick={() => {
        send({ type: "reset" });
      }}>清空</button>
    </form>
    {error && <p role="alert">{error}</p>}
    {snapshot?.failed && <p role="alert">搜索失败，请重试。</p>}
    <section>
      <div className="summary" aria-live="polite">
        <b>{snapshot ? "共 " + snapshot.rows.length + " 条" : "搜索结果"}</b>
        {snapshot?.pending && <span>搜索中…</span>}
        {snapshot?.more && <button disabled={snapshot.pending} onClick={() => send({ type: "more" })}>
          {snapshot.failed ? "重试本页" : "加载更多"}
        </button>}
      </div>
      <ul>{snapshot?.rows.map(row => <li key={row.id}>{row.title}</li>)}</ul>
    </section>
    <footer>
      <label><input type="checkbox" checked={enabled} onChange={e => {
        setEnabled(e.target.checked); send({ type: "metrics", enabled: e.target.checked });
      }} />本地打点</label>
      <button className="quiet" disabled={!enabled} onClick={() => send({ type: "drain" })}>读取并清空</button>
      <output>{report}</output>
    </footer>
  </main>;
}
createRoot(document.getElementById("root")!).render(<SearchPanel />);
