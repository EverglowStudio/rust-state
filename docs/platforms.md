# 五端 UI 与验证记录

验证日期为 2026-12-12。以下路径以仓库根目录为基准。所有示例共用 [Search](../demo/src/search.rs)、[Session](../demo/src/session.rs) 与 [本地合成目录](../demo/src/catalog.rs)。生成代码、工具下载、编译输出不提交到 Git。

## 同一个会话接口

| UI 调用 | Rust 语义 |
| --- | --- |
| `start(query)`、`more()`、`reset()` | 返回是否入队。失败时提示用户，不能自行修改偏移或合成业务成功 |
| `subscribe()` → `next()` | 首次返回当前快照，之后等待变化。只保留最新值，每个观察者串行读取 |
| `enable_metrics`、`drain_metrics` | 在有授权的单一导出者中使用。Web 提供本地读取演示。ArkTS 桥用 JSON 返回相同的指标批次 |
| `shutdown()` | 由根所有者发起，结束任务并关闭流。终帧 `closed=true`，再读返回空值 |

值快照包含 `revision`、`rows[{id,title}]`、`pending`、`more`、`failed`、`closed`。桥接层禁止传入任意回包。按钮可以根据 pending 禁用，但重复加载的最终判断在 Rust。修订号在 Rust 内为 `u64`，当前 JS 示例只展示小范围数字，不以 JS 数字作为生产同步游标。

## iOS 和 macOS

[SwiftUI 组件](../ui/apple/SearchPanel.swift)将页面作为示例会话的所有者。SwiftUI 的 `.task` 读取流，取消处理器调用 `shutdown` 唤醒等待中的 `next`。如果多页面共享账号会话，应把所有者提升到账号作用域。生成的 Swift 文件与组件一起放入同一 target。

```sh
tools/native.sh
tools/smoke-native.sh
```

这两个脚本按 macOS 构建。前者从当前 dylib 生成 `target/generated/search_demo.swift`、FFI 头文件、modulemap 和 Kotlin 绑定。后者编译包含 SwiftUI 组件的 macOS 验证程序，实跑 [Swift 消费者](../ui/apple/Smoke.swift)，再用 iPhone Simulator SDK 对组件做类型检查。它还会执行下面的 Kotlin 消费验证。

## Android

[Compose 组件](../ui/android/SearchPanel.kt)使用 `LaunchedEffect` 串行读取快照，在 `NonCancellable` 清理区间等待 `shutdown()`，随后关闭订阅和会话的 JVM 句柄。这里的 `close()` 用于释放绑定对象，不能取代异步业务关闭。

```sh
tools/smoke-native.sh
tools/check-compose.sh
```

前者需要 Kotlin CLI、JDK、JNA 5.18.1 与协程库，自动下载并校验 JNA。可用 `COROUTINES_JAR` 指定协程 jar。后者使用 Kotlin 的 Compose 编译插件、AndroidX Compose 1.9.0 和 Material 3 1.3.2 编译实际组件，默认读取 Homebrew 的 Kotlin lib 目录，可用 `KOTLIN_LIB` 指定。它复用前者生成的 Kotlin 绑定。这里没有 Android Gradle 工程或 APK。

## Web

[Worker](../ui/web/src/worker.ts)持有 Wasm 句柄并读取单个 Rust 订阅。[客户端](../ui/web/src/client.ts)把最新快照分发给 [React 的 useSyncExternalStore](../ui/web/src/main.tsx)。多个 React 组件可以订阅同一客户端。关闭时等待 Rust 和拉流循环结束，再释放 Wasm 对象和 Worker。浏览器直接销毁页面时无法保证异步清理完成，不能依赖这个时机提交业务数据。

需要 Rust 的 `wasm32-unknown-unknown` 目标、与锁文件一致的 `wasm-bindgen-cli 0.2.127`、Bun 和 Node。若 CLI 不在 PATH 中，通过 `WASM_BINDGEN` 指向其可执行文件。

```sh
rustup target add wasm32-unknown-unknown
cargo install wasm-bindgen-cli --version 0.2.127 --locked
tools/wasm.sh
cd ui/web
bun install --frozen-lockfile --ignore-scripts
bun run build
bun run dev
```

打开开发服务器输出的本地地址。可先勾选「本地打点」，再搜索 `rust`，加载两次更多，最后点击「读取并清空」。将得到三条 `page_nonempty`。再读一次应没有事件。已安装 Playwright Chromium 时可在 `ui/web` 下执行 `node smoke.mjs`。首次安装浏览器可使用 `bunx playwright install chromium`。

## Electron

[主进程入口](../ui/electron/main.cjs)为本地构建产物注册 `search://local`，只服务允许的资源。启用沙箱与上下文隔离，关闭 Node 集成。桌面示例复用上面的 Wasm Worker 和 React UI，减少两套桥接契约。原生桌面应用可以继续用已有 N-API 宿主，把同一意图和快照接到它的客户端。这里未实现第二份桌面 N-API 包。

用 Electron 44.1.1 可执行文件启动。执行前先完成 Web 构建，并把 `ELECTRON_PATH` 指向本地 Electron 可执行文件。

```sh
"$ELECTRON_PATH" ui/electron/main.cjs
(cd ui/web && ELECTRON_PATH="$ELECTRON_PATH" node smoke.mjs)
```

## HarmonyOS

[ArkUI 组件](../ui/harmony/SearchPanel.ets)调用[原生 N-API 类](../ui/harmony/native/src/lib.rs)。每个类实例拥有一个 Rust 会话和一个订阅，`nextJson()` 返回一整帧，页面重建后通过所有者身份阻止旧订阅更新新页面。桥接 crate 单独锁定了指定修订的 ohos-rs，其他平台和根库无需解析此 Git 依赖。

```sh
rustup target add aarch64-unknown-linux-ohos
tools/ohos.sh
node tools/check-arkts.cjs
```

可用 `OHOS_NDK_HOME` 指定包含 `native` 和 `ets` 的 OpenHarmony SDK 根目录。把 `target/ohos/aarch64-unknown-linux-ohos/release/libsearch_ohos.so` 放到业务项目的 `entry/libs/arm64-v8a/`，通过 [Index.d.ts](../ui/harmony/Index.d.ts) 声明 `libsearch_ohos.so` 模块，将页面加入宿主页面配置。语法脚本只解析 ArkTS，未运行完整 hvigor 类型检查或 HAP 构建。

## 实测范围

| 对象 | 验证结果 |
| --- | --- |
| 通用库与搜索 | 工作区 19 项 Rust 测试通过，另一个 Cargo 工作区 1 项防抖测试通过。`cargo fmt` 与 `cargo clippy --workspace --all-targets --all-features -- -D warnings` 通过 |
| 真实 Rust Actor | CLI 录制 7 步并从文件回放，得到 44 行。19 步 TypeScript 对照逐步匹配，忽略第 4、17 步，产生 5 个可计量结果 |
| 负对照 | 在隔离副本中分别将翻页改为按显示数推进、取消改为不注销、补齐失败映射到取候选失败、跳过回放事实校验，四项均触发对应断言。限于四个定向修改 |
| Apple | Swift 6 + macOS dylib 实跑得到 19、39、44。SwiftUI 组件通过 arm64 iOS 17 模拟器目标类型检查 |
| Android | Kotlin/JVM + JNA 真实调用同一 dylib，得到 19、39、44。Compose 组件通过编译 |
| 移动目标 | 已安装的 Rust 1.90 工具链对 `search-demo` 运行 `cargo check --lib`，覆盖 `aarch64-apple-ios-sim` 和 `aarch64-linux-android` |
| Web 与 Electron | Rust 1.98.0 构建 release Wasm，TypeScript 类型检查和 Vite 构建通过。Playwright 在 Chromium 和 Electron 上实跑分页、指标读取及清空、重置、精确匹配及关闭 |
| HarmonyOS | ARM64 release 动态库构建通过，确认 ELF 架构、N-API 注册符号与动态链接。ArkTS 通过 DevEco SDK 语法解析 |

未实跑 iOS、Android 或 HarmonyOS 设备。未测真实账号、网络、数据库、上报服务、长时间内存行为或产品性能，以上验证不覆盖这些范围。
