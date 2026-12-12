# 同一份 UniFFI 接口的五端示例

2026-12-12 在 Apple Silicon macOS 上验证。以下命令以仓库根目录为工作目录。生成代码和二进制位于 `target/`、`ui/generated/` 和各应用的构建目录，Git 保存的是业务源码、生成脚本与测试。

| 端 | 绑定与读取方式 | 本次验证 |
| --- | --- | --- |
| Apple | [SwiftUI](../ui/apple/SearchPanel.swift) 通过 `for try await` 消费 `UniFfiStream<Snapshot>` | macOS [Swift 6 程序](../ui/apple/Smoke.swift)实跑，iOS 模拟器 SDK 类型检查，iOS ARM64 Rust 目标检查 |
| Android | [Compose](../ui/android/SearchPanel.kt) 在 `LaunchedEffect` 中 `collect` | [Kotlin/JVM + JNA](../ui/android/Smoke.kt) 实跑，Compose 编译，Android ARM64 Rust 目标检查 |
| Web | [React](../ui/web/src/main.tsx) → [DedicatedWorker](../ui/web/src/worker.ts) → 生成的 Wasm | 严格 TypeScript、Vite 构建、Chromium 开发服务器与生产预览均实跑 |
| Electron | [本地窗口](../ui/electron/main.cjs) → 生成的 preload → 原生 N-API | 真实 Electron 页面实跑，验证 preload 已加载 |
| HarmonyOS | [ArkUI 页面](../ui/harmony/entry/src/main/ets/pages/SearchPanel.ets) → 生成的 ArkTS、OHOS Node-API | DevEco 编译 ARM64 动态库、HAR 和未签名 HAP，包内含原生库和 `ets/modules.abc` |

前四个宿主均显示 **19、39、44** 行，核对三个开始事件和三个结果事件。Web 与 Electron 还覆盖超长关键词、读取清空、重置、单个结果、空白查询和关闭。移动端未进行真机交互、签名或商店发布。

## 生成器为什么单独构建

[根清单](../Cargo.toml)固定 `EverglowStudio/uniffi-rs@ac09e6a9ba8305eac894f633841f629d62a8c7c4`。[build-bindgen.sh](../tools/build-bindgen.sh) 用 `cargo metadata --locked` 找到同一版本的 `uniffi/Cargo.toml`，直接用 fork 自带的 `Cargo.lock` 和 `cli-ohos` 构建 `uniffi-bindgen`。CLI 与业务动态库分两次构建，防止 Cargo 合并 feature 后把 N-API 依赖带进业务库，导致 `_napi_*` 符号无法解析。

[ArkTS 生成器](https://github.com/EverglowStudio/uniffi-rs/blob/ac09e6a9ba8305eac894f633841f629d62a8c7c4/uniffi_js_facade/src/ark.rs)在对象和会话内部通过 `ArkStreamLifecycle` 管理流。业务端保留 `UniFfiStream<Snapshot>` 的类型，清理时无需把快照强转为 `ArkValue`。原生拉取出错时，只有对象关闭引发的取消会被当作流结束，其余异常按 `Error` 重抛，符合 DevEco 的 `arkts-limited-throw` 规则。可在 fork 的[生命周期测试](https://github.com/EverglowStudio/uniffi-rs/blob/ac09e6a9ba8305eac894f633841f629d62a8c7c4/uniffi_bindgen_javascript/tests/ark-lifecycle.cjs)中查看记录解码、取消和清理断言。

## Rust 门面

[完整门面](../demo/src/session.rs)只导出 `Session.open()`、`dispatch(intent)`、`snapshot()`、`updates()`、`enable_metrics(enabled)`、`drain_metrics()` 和 `shutdown()`。编译导出 crate 时启用 `macro-scaffolding`、`async-runtime`、`default-async-runtime-tokio`、`wasm-unstable-single-threaded`。生成的宿主按原 Rust 模块路径引用 DTO，因此 [search 和 session 模块](../demo/src/lib.rs)公开可见。`Reply`、`Work`、`TaskId` 及 QA 文件没有导出到 FFI。

```rust
use futures_util::StreamExt;
use search_demo::{Intent, Session, SessionError};

async fn first_page() -> Result<(), SessionError> {
    let session = Session::open().await?;
    let mut stream = session.updates();
    session.enable_metrics(true); // 仅演示已取得授权的调用方
    session.dispatch(Intent::Start { query: "rust".into() }).await?;
    while let Some(frame) = stream.next().await {
        let snapshot = frame?;
        if !snapshot.view.pending {
            assert_eq!(snapshot.view.rows.len(), 19);
            break;
        }
    }
    let report = session.drain_metrics();
    assert_eq!(report.events.len(), 2);
    session.shutdown().await
}
```

每次 `updates()` 都独立订阅。观察变化时直接从流收首帧，`snapshot()` 供一次性读取。UI 提交 `Start { query }`、`More`、`Retry`、`Reset`。`dispatch` 的成功表示本次输入已处理，最终结果看 `snapshot.view`。`Snapshot.revision` 在 JS 和 ArkTS 为 `bigint`。取消某个页面的流只释放它的读者，共享会话由创建它的所有者关闭。

## Apple

```swift
let session = try await Session.open()
let updates = session.updates()
try await session.dispatch(intent: .start(query: "rust"))
for try await frame in updates {
    if !frame.view.pending { break }
}
try await updates.close()
try await session.shutdown()
```

[SwiftUI 组件](../ui/apple/SearchPanel.swift)把会话放在页面 `.task` 生命周期内。切换页面时关闭流与会话，并校验实例身份，防止旧任务更新新页面。生成的 Swift 文件和组件放在同一 target。

## Android

```kotlin
val session = Session.open()
try {
    session.dispatch(Intent.Start("rust"))
    val page = session.updates().first { !it.view.pending }
    check(page.view.rows.size == 19)
} finally {
    withContext(NonCancellable) {
        try { session.shutdown() } finally { session.close() }
    }
}
```

`first` 来自 `kotlinx.coroutines.flow`。生成的 `UniFfiStream` 是单次收集的 Flow，收集结束会释放订阅。`shutdown()` 等待业务退出，`close()` 释放 Kotlin 对 Rust 对象的引用。[Compose 页面](../ui/android/SearchPanel.kt)示范长期收集和取消。

两端在 macOS 上使用 Xcode、JDK、Kotlin 和协程库。`smoke-native.sh` 自动生成两份绑定并校验 JNA 下载摘要。`check-compose.sh` 使用已生成的 Kotlin JAR、Compose 编译插件及 AndroidX 依赖。

```sh
tools/smoke-native.sh
tools/check-compose.sh
# 本机的 iOS 与 Android Rust 目标安装在 1.93.0 工具链
cargo +1.93.0 check --locked -p search-demo --target aarch64-apple-ios --target aarch64-linux-android
```

## Web 与 Electron

[生成脚本](../tools/javascript.sh)调用 `uniffi-bindgen javascript build --napi-flavor electron`，一次生成 browser、node、electron 三个入口。两端共用[消费代码](../ui/web/src/host.ts)和 React 组件。Web 在独立 Worker 内导入 `browser/platform.js`，Electron 的渲染进程导入 `electron/platform.js`。各端 API 由生成的 TypeScript 声明约束。

```ts
// 位于 ui/web/src/worker.ts 时使用此导入
import * as platform from "../../generated/browser/platform.js";

const owner = await platform.search_demo.Session.open();
try {
  await owner.dispatch({ tag: "Start", query: "rust" });
  for await (const frame of owner.updates()) {
    if (!frame.view.pending) break;
  }
} finally {
  try { await owner.shutdown(); }
  finally { platform.releaseReference(owner); await platform.close(); }
}
```

`platform.close()` 只在整个 Worker 或渲染上下文退出时调用。Electron 使用生成的 `ui/generated/electron/preload.cjs` 加载 `.node`。为允许该 preload 加载原生模块，示例窗口设置 `sandbox: false`、`contextIsolation: true`、`nodeIntegration: false`。协议处理器只提供打包的本地 HTML、JS 和 CSS，禁止弹窗和页面跳转。不要用这个窗口加载外部页面。

```sh
rustup target add wasm32-unknown-unknown
tools/javascript.sh
cd ui/web
bun install --frozen-lockfile
bun run build
# 首次使用 Playwright 时安装 Chromium
bunx playwright install chromium
node smoke.mjs
ELECTRON_PATH="/path/to/Electron.app/Contents/MacOS/Electron" node smoke.mjs
# 交互查看浏览器示例
bun run dev
```

## HarmonyOS

[构建脚本](../tools/ohos.sh)调用 `javascript build-ohos`，每次在新的临时目录中生成 host 和 HAR，再由本地 OHPM 和 Hvigor 编译[独立的 ArkUI 工程](../ui/harmony/build-profile.json5)。`DEVECO_HOME` 默认指向 `/Applications/DevEco-Studio.app/Contents`，脚本使用其 SDK、JBR、Node、OHPM 与 Hvigor。目标为 HarmonyOS 6.0.0 API 20、ARM64。

```ts
import { search_demo } from 'search-demo'
import { releaseReference } from 'search-demo/platform'

const session = await search_demo.Session.open()
const stream = session.updates()
try {
  await session.dispatch(search_demo.Intent.Start({ query: 'rust' }))
  while (true) {
    const step = await stream.next()
    if (step.kind === 'done') break
    if (step.kind === 'error') throw step.error
    if (!step.value.view.pending) break
  }
} finally {
  try { await stream.cancel() }
  finally {
    try { await session.shutdown() } finally { releaseReference(session) }
  }
}
```

这里的 `next()` 和 `cancel()` 都属于 fork 生成的 `UniFfiStream`。完整页面在生命周期方法中启动异步函数，并处理页面消失早于 `open()` 返回的情况。

```sh
rustup target add aarch64-unknown-linux-ohos
tools/ohos.sh
```

本地库为 `ui/harmony/generated/search-demo.har`。应用位于 `ui/harmony/entry/build/default/outputs/default/entry-default-unsigned.hap`。HAR 使用本地 `0.1.0` 元数据。打包工具会提示模块版本、源码随包和缺少签名，安装到真机还需要产品自己的签名。
