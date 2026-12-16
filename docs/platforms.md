# 同一份 UniFFI 接口的五端示例

下表列出各端示例和检查范围。构建脚本面向 Apple Silicon macOS，需要 Rust 1.98.0、Bash 和 Python 3。以下命令以仓库根目录为工作目录。生成代码和二进制位于 `target/`、`ui/generated/` 和各应用的构建目录，Git 保存的是业务源码、生成脚本与测试。

| 端 | 绑定与读取方式 | 检查范围 |
| --- | --- | --- |
| Apple | [SwiftUI](../ui/apple/SearchPanel.swift) 通过 `for try await` 消费 `UniFfiStream<Snapshot>` | macOS [Swift 6 程序](../ui/apple/Smoke.swift)，iOS 模拟器 SDK 类型检查，iOS ARM64 Rust 目标检查 |
| Android | [Compose](../ui/android/SearchPanel.kt) 在 `LaunchedEffect` 中 `collect` | [Kotlin/JVM + JNA](../ui/android/Smoke.kt)，Compose 编译，Android ARM64 Rust 目标检查 |
| Web | [React](../ui/web/src/main.tsx) → [DedicatedWorker](../ui/web/src/worker.ts) → 生成的 Wasm | 严格 TypeScript、Vite 构建、Chromium 开发服务器与生产预览冒烟测试 |
| Electron | [本地窗口](../ui/electron/main.cjs) → 生成的 preload → 原生 N-API | 启动 Electron 并验证 preload 已加载 |
| HarmonyOS | [ArkUI 页面](../ui/harmony/entry/src/main/ets/pages/SearchPanel.ets) → 生成的 ArkTS、OHOS Node-API | DevEco 编译 ARM64 动态库、HAR 和未签名 HAP，包内含原生库和 `ets/modules.abc` |

前四个宿主预期依次显示 **19、39、44** 行，核对三个开始事件和三个结果事件。Web 与 Electron 还覆盖超长关键词、读取清空、重置、单个结果、空白查询和关闭。这些检查不涵盖移动端真机交互、签名或商店发布。

## 两个页面如何共用搜索

先确定两个页面要显示几份结果。下面的[双页面示例](../ui/web/shared-session.mjs)让列表和详情共用一个会话。列表离开时，详情仍然可以搜索、接收结果。

| 需求 | Rust 端 | 页面离开时 |
| --- | --- | --- |
| 同一份搜索，两个读者 | 上层打开一个 `Session`，每个页面各调用一次 `updates()` | 只停本页订阅。另一个读者继续收帧，最后由上层等待 `shutdown()` |
| 各自独立的关键词和翻页位置 | 每页各持有一个 `Session` | 各自停订阅，等待自己的会话退出 |
| 同一条业务规则同时管两个请求 | 参考[双面板测试](../tests/parallel.rs)，每个面板单独保存任务号，`accepts` 同时检查面板和任务号 | 页面先停自己的订阅。要取消本面板的在途请求，再发 `Edit::Cancel(pane)`。规则调用 `cancel_slot` |

两个页面向同一个演示会话提交 `Start`，后一次会取消前一次搜索。仅停止观察不会取消业务工作。Kotlin 可取消收集它的协程。Web 和 Electron 在进入读取循环前保留 `const stream = owner.updates()`，页面卸载时执行 `await stream.cancel()`。即使 `next()` 仍在等待，也能主动结束本页观察。

先由上层打开会话，把同一个 `Session` 传给两个页面。两个页面都可以发命令和读流。只有上层管理指标授权、读取并清空指标，退出时等待 `shutdown()`。示例的[生命周期配置](../demo/uniffi.toml)只有两行，四种语言都用这份配置。

```toml
[bindings.lifecycle]
close_methods = { Session = "shutdown" }
```

生成的关闭方法会等待清理并释放对象引用。多个调用者共享关闭结果，失败也能再次读到。先取需要的快照和指标，再退出。Swift 和 Kotlin 的 `use` 会在正常返回、抛错或任务取消时等待关闭。两个页面共用会话时，创建会话的上层调用一次 `use`。页面只借用会话，不调用 `use` 或 `shutdown()`。Web 和 Electron 在整个 Worker 或渲染进程退出时才关闭平台。

`dispatch` 返回时，规则已经处理输入。I/O 结果由 `updates()` 提供。先创建流或先提交都可以，首次拉取读到当时的最新视图。若已有读取循环，提交前收到的空闲帧不能用来确认新请求。快速完成时，读者可能直接看见结果，测试无需等到 `pending == true` 才继续。

下方代码在全新会话中提交首次搜索，再拉首帧，所以可以等 `!view.pending`。复用会话时，还要核对这次操作的目标和结果。例如搜索看 `view.query` 与 `view.failed`，翻页看新增行或失败。`revision` 只表示视图变化，不能确认某次命令成功。

若页面显示 `view.failed`，重试按钮发送 `Retry`。[搜索规则](../demo/src/search.rs)根据失败阶段选择重新查找或接着读取当前页。页面无需保存请求参数来重发。对照[失败与重试测试](../demo/tests/search.rs)和[双订阅测试](../demo/tests/session.rs)，可分别核对任务替换和每次转换只打一次点。

## 生成器为什么单独构建

[演示清单](../demo/Cargo.toml)用完整 Git 提交号固定 UniFFI 和 rust-runtime。[独立锁文件](../demo/Cargo.lock)记录实际解析结果。[build-bindgen.sh](../tools/build-bindgen.sh) 先构建 demo，再从 `cargo metadata --locked` 取得它直接依赖的 UniFFI 清单。生成器使用这次检出中的锁文件和 `cli-ohos` 功能构建，按完整提交号隔离编译目录。即使两个提交的 crate 版本相同，也能用到当前锁定的生成器。CLI 与业务动态库分两次构建，防止 Cargo 合并 feature 后把 N-API 依赖带进业务库，导致 `_napi_*` 符号无法解析。

[ArkTS 生成器](https://github.com/EverglowStudio/uniffi-rs/blob/e6fc99c9442a8174dab02e15388c7a87bb979606/uniffi_js_facade/src/ark.rs)在对象和会话内部通过 `ArkStreamLifecycle` 管理流。业务端保留 `UniFfiStream<Snapshot>` 的类型，清理时无需把快照强转为 `ArkValue`。原生拉取出错时，只有对象关闭引发的取消会被当作流结束，其余异常按 `Error` 重抛，符合 DevEco 的 `arkts-limited-throw` 规则。示例见 [ArkUI 页面](../ui/harmony/entry/src/main/ets/pages/SearchPanel.ets)。

## Rust 门面

[完整门面](../demo/src/session.rs)只导出 `Session.open()`、`dispatch(intent)`、`snapshot()`、`updates()`、`enable_metrics(enabled)`、`drain_metrics()` 和 `shutdown()`。编译导出 crate 时启用 `macro-scaffolding`、`default-async-runtime-tokio`、`wasm-unstable-single-threaded`。生成的宿主按原 Rust 模块路径引用 DTO，因此 [search 和 session 模块](../demo/src/lib.rs)公开可见。`Reply`、`Work`、`TaskId` 及 QA 文件没有导出到 FFI。

```rust
use futures_util::StreamExt;
use search_demo::{Intent, Session, SessionError};

async fn first_page(session: &Session) -> Result<(), SessionError> {
    let mut stream = session.updates();
    session.dispatch(Intent::Start { query: "rust".into() }).await?;
    while let Some(frame) = stream.next().await {
        let snapshot = frame?;
        if !snapshot.view.pending {
            assert_eq!(snapshot.view.rows.len(), 19);
            break;
        }
    }
    Ok(())
}

async fn run() -> Result<(), SessionError> {
    let owner = Session::open().await?;
    owner.enable_metrics(true); // 示例已经获得授权
    let page = first_page(&owner).await;
    let report = owner.drain_metrics();
    let closed = owner.shutdown().await;
    page.and(closed)?;
    assert_eq!(report.events.len(), 2);
    Ok(())
}
```

只读一次时可用 `snapshot()`。持续展示时直接从 `updates()` 取首帧和后续变化。`Snapshot.revision` 在 JS 和 ArkTS 为 `bigint`。每个读者都可以跳过中间帧。需要逐步核对时，使用 [TestStore 和受控录制](guide.md)，不要从 UI 帧数反推命令数。

## Apple

[Swift 双页面示例](../ui/apple/Smoke.swift)中，`sharedSearch` 只关闭列表的流，详情仍读到 19 行。上层 `checkSharedSession` 只领取一次指标，离开 `use` 时等待会话关闭。

以下单页组件各自创建并关闭会话。共用时，从上层传入 `session`，页面只执行 `session.updates()` 的读取循环。退出时取消本页任务，`use` 放在上层。

```swift
let owner = try await Session.open()
try await owner.use { session in
    try await session.dispatch(intent: .start(query: "rust"))
    for try await snapshot in try session.updates() {
        if !snapshot.view.pending { break }
    }
}
```

[SwiftUI 组件](../ui/apple/SearchPanel.swift)把会话放在页面 `.task` 生命周期内。切换页面时关闭流与会话，并校验实例身份，防止旧任务更新新页面。生成的 Swift 文件和组件放在同一 target。

## Android

[Kotlin 双页面示例](../ui/android/Smoke.kt)中，`sharedSearch` 等待列表的收集协程停止，详情仍可搜索。上层 `checkSharedSession` 在退出 `use` 前检查指标。

下方 `use` 适合独占会话。借用会话时，让 `LaunchedEffect(session)` 只收集 `session.updates()`。Compose 离开组合时会取消这次收集。

```kotlin
Session.open().use { session ->
    session.dispatch(Intent.Start("rust"))
    val page = session.updates().first { !it.view.pending }
    check(page.view.rows.size == 19)
}
```

`first` 来自 `kotlinx.coroutines.flow`。生成的 `UniFfiStream` 是单次收集的 Flow，收集结束会释放订阅。会话的 `use` 由 UniFFI 生成，不需要手写 `NonCancellable` 或额外释放句柄。[Compose 页面](../ui/android/SearchPanel.kt)示范长期收集和取消。

两端在 macOS 上使用 Xcode、JDK、Kotlin 和协程库。`tools/smoke-native.sh` 在仓库根目录执行 `generate --manifest-path demo/Cargo.toml`，让两端都读取 `demo/uniffi.toml`，并校验 JNA 下载摘要。检查配置是否生效时，确认生成的 `Session` 有等待关闭的 `use` 方法。`check-compose.sh` 使用已生成的 Kotlin JAR、Compose 编译插件及 AndroidX 依赖。

```sh
tools/smoke-native.sh
tools/check-compose.sh
rustup target add aarch64-apple-ios aarch64-linux-android
cargo check --locked --manifest-path demo/Cargo.toml --target aarch64-apple-ios --target aarch64-linux-android
```

## Web 与 Electron

[生成脚本](../tools/javascript.sh)调用 `uniffi-bindgen javascript build --napi-flavor electron`，一次生成 browser、node、electron 三个入口。两端共用[消费代码](../ui/web/src/host.ts)和 React 组件。Web 在独立 Worker 内导入 `browser/platform.js`，Electron 的渲染进程导入 `electron/platform.js`。各端 API 由生成的 TypeScript 声明约束。

[双页面示例](../ui/web/shared-session.mjs)通过生成的 Node 入口实际调用 Rust。列表和详情各自保留流的句柄。一个页面在等待下一帧时离开，`cancel()` 会让该次 `next()` 以 `UniffiCancelled` 结束。要等待取消和读取两者都结束，其余错误照常处理。

```ts
import type { SearchView, Session } from "../../generated/components/search_demo/index.js";
import { UniffiError } from "../../generated/shared/uniffi_runtime.js";

function observe(session: Session, render: (view: SearchView) => void) {
  const stream = session.updates();
  let leaving = false;
  const reader = (async () => {
    try {
      for await (const frame of stream) {
        if (!leaving) render(frame.view);
      }
    } catch (error) {
      if (!leaving || !(error instanceof UniffiError) ||
          error.errorName !== "UniffiCancelled") throw error;
    }
  })();
  return {
    reader,
    async leave() {
      leaving = true;
      try { await stream.cancel(); }
      finally { await reader; }
    }
  };
}
```

每页调用一次 `const page = observe(session, render)`。立即用 `page.reader.catch(reportError)` 监听异步错误。页面退出时由上层等待 `page.leave()`。单页示例的[宿主](../ui/web/src/host.ts)还拥有整个 Worker，会等订阅退出再关闭平台。关闭失败时调用方能收到错误，页面不会提前报告成功。

Electron 使用生成的 `ui/generated/electron/preload.cjs` 加载 `.node`。为允许该 preload 加载原生模块，示例窗口设置 `sandbox: false`、`contextIsolation: true`、`nodeIntegration: false`。协议处理器只提供打包的本地 HTML、JS 和 CSS，禁止弹窗和页面跳转。不要用这个窗口加载外部页面。

```sh
rustup target add wasm32-unknown-unknown
tools/javascript.sh
cd ui/web
bun install --frozen-lockfile
bun run build
node shared-session.mjs
bun test shutdown.test.js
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
  finally { await session.shutdown() }
}
```

这里的 `next()` 和 `cancel()` 都属于 fork 生成的 `UniFfiStream`。完整页面在生命周期方法中启动异步函数，并处理页面消失早于 `open()` 返回的情况。

```sh
rustup target add aarch64-unknown-linux-ohos
tools/ohos.sh
```

本地库为 `ui/harmony/generated/search-demo.har`。应用位于 `ui/harmony/entry/build/default/outputs/default/entry-default-unsigned.hap`。HAR 使用本地 `0.1.0` 元数据。打包工具会提示模块版本、源码随包和缺少签名，安装到真机还需要产品自己的签名。
