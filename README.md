# rust-state

一个 crate 提供纯状态机、测试和回放。启用 `runtime` 后，五端可共用同一套异步会话。UI 提交 `Intent`，Rust 串行处理输入、执行异步工作，把带版本的只读快照交给各平台。一次决策产生一份 `Transition`，测试、打点和回放都能逐步检查它。

[设计与取舍](docs/design.md) · [五端调用与构建](docs/platforms.md) · [调研依据](docs/evidence.md) · [TCA 式测试](demo/tests/search.rs) · [真实 Actor 回放](demo/examples/replay.rs)

## 先用纯 Rust 跑通一次保存

从仓库根目录运行独立草稿示例。它只依赖 `rust-state`，首次运行也可以离线。

```sh
cargo run --locked --offline --manifest-path consumers/autosave/Cargo.toml
cargo test --locked --offline --manifest-path consumers/autosave/Cargo.toml
```

读[宿主的完整调用](consumers/autosave/src/main.rs)和[草稿规则与测试](consumers/autosave/src/lib.rs)。编辑产生一次等待，宿主从 `Run` 取得任务号，再以同一个号交还结果。例子把逻辑时间从 120 ms 推进到 420 ms，立即验证保存事实。`send` 和 `receive` 沿用上一次时间，计时场景请用 `dispatch_at`。

在与本仓并列的新项目中，最小依赖只有一行。Cargo 包名为 `rust-state`，Rust 代码从 `rust_state` 导入。默认功能没有普通依赖，独立消费无需检出运行时、演示或绑定仓库。

```toml
[dependencies]
rust-state = { path = "../rust-state" }
```

## 按工作由谁执行选择入口

| 需要什么 | 直接从这里开始 | 何时算完成 |
| --- | --- | --- |
| 自己控制时钟、输入与回复 | 根库 [Store](consumers/autosave/src/main.rs) | 每次提交返回一次转换，宿主负责执行效果 |
| 一次异步调用里串行写入、读回 | 根库 [run_operation](demo/examples/operation.rs) | 调用者的执行器得到最终结果，无须引入 UniFFI |
| 多个调用者等待同一项工作 | 运行时 [Calls](src/runtime/in_flight.rs) 和[受控示例](tests/in_flight.rs) | 每位调用者取得原结果，首次完成或最后一人退出时结算一次 |
| 多次提交、取消和跨端订阅 | 运行时 [Engine](src/runtime/mod.rs) 与[会话](demo/src/session.rs) | dispatch 确认接纳，业务结果在快照流中，退出时关闭会话 |
| 验证任务顺序与输出 | 根库 [TestStore](demo/tests/search.rs) | `finish()` 检查所有工作完成 |
| 排查合成录制 | 根库 [Recording](src/replay.rs) 与[示例命令](demo/examples/replay.rs) | `replay()` 一次返回终态或首个结构偏差，`metrics()` 可单独读取指标 |

## 多个调用者共享一次保存

在持有会话锁时调用 `Calls::call`。业务用一个事实指明加入哪个任务或拒绝请求。只有新的 `Run` 才构造工作。返回的 Future 已经绑定取消清理，解锁后可直接等待或丢弃。第一个结果或最后一次退出通过原会话的 `settle` 结算，其他等待者仍能拿到原始成功值或错误。

```sh
cargo test --locked -p rust-state --features runtime --test in_flight
```

[完整测试](tests/in_flight.rs)覆盖未轮询就退出、依赖工作释放时重入、同号任务换会话和进行中开始录制。接入前请看[锁边界与终态约束](docs/design.md#多个调用者等待同一项工作)。

## 运行完整的异步搜索和回放示例

本仓使用 Rust 1.98.0。运行仓库内的工作区命令前，把 `EverglowStudio/rust-state`、`EverglowStudio/rust-runtime` 和 `EverglowStudio/uniffi-rs` 放在同一目录下，保持仓库原名。两个库使用 `main`，UniFFI 使用 `frain/dev`。Cargo 解析工作区时会读取 [demo 清单](demo/Cargo.toml)，只有 demo 引入 UniFFI。以下命令在 `rust-state` 根目录执行。

```sh
cargo run --locked -p search-demo --example session
cargo run --locked -p search-demo --example operation
tools/check.sh
# 安装了 wasm32-unknown-unknown 目标后
cargo check --locked --workspace --all-features --target wasm32-unknown-unknown
```

`tools/check.sh` 分别测试默认、`serde`、`runtime` 和全功能工作区，检查格式、Clippy、独立消费者、录制与回放。已缓存锁文件中的依赖时，可设置 `CARGO_NET_OFFLINE=true` 离线验证。

合成目录有 45 个候选，编号 20 的记录已删除。每次取 20 个候选，三页累计显示 **19、39、44 行**。三次有效请求各有一个开始事件和一个结果事件。指标默认关闭，示例显式开启并读出本地事件，未接入线上统计。

```sh
dir=$(mktemp -d)
cargo run --locked -p search-demo --example replay -- record "$dir/qa.json"
cargo run --locked -p search-demo --example replay -- inspect "$dir/qa.json"
cargo run --locked -p search-demo --example replay -- verify "$dir/qa.json"
```

`inspect` 默认只显示步骤、接纳结果和计数。`record` 和 `verify` 应输出 `replayed 7 steps, 44 rows`。只有录制命令启动 Actor。验证命令从检查点重算决策，不执行请求，也不写入打点队列。文件包含原始输入和状态，只可用于可信的合成 QA 数据。

## 在其他仓库复用

| 所需能力 | `rust-state` 功能 | 业务仓负责 |
| --- | --- | --- |
| 纯状态转换、串行操作、虚拟时间、穷尽断言、内存回放、指标缓冲 | [默认入口](src/lib.rs) | 定义 `Feature`，在宿主执行工作 |
| 序列化状态、转换与 QA 录制 | `serde` | 为相关业务类型实现序列化和反序列化 |
| 共享调用、任务取消、快照订阅、指标收集和 QA 录制 | [`runtime`](src/runtime/mod.rs) | 把仓库或 SDK 封装为 `Work → Future<Reply>` |
| 五端绑定 | [search-demo](demo/src/session.rs) 展示业务接线 | 应用直接引入 UniFFI，导出具体会话和 DTO |

`serde` 和 `runtime` 可以单独开启，也可以组合。在同级的业务仓中，带持久化 QA 的跨端会话可使用下列依赖。

```toml
[dependencies]
rust-state = { path = "../rust-state", features = ["runtime", "serde"] }
rust-runtime = { path = "../rust-runtime" }
uniffi = { path = "../uniffi-rs/uniffi", default-features = false, features = ["macro-scaffolding", "default-async-runtime-tokio", "wasm-unstable-single-threaded"] }
```

`Engine`、`Published`、`Calls`、`Completion` 和 `RuntimeFeature` 都从 `rust_state` 导入。直接使用 `BoxStream`、`ActorError` 或计时器的业务代码从 `rust_runtime` 导入。构建时用 `cargo tree -e normal -i rust-runtime` 确认应用、状态层和 `uniffi_core` 指向同一份任务库，共享线程局部调用上下文。

## 各端入口

[SwiftUI](ui/apple/SearchPanel.swift) · [Compose](ui/android/SearchPanel.kt) · [React Worker](ui/web/src/worker.ts) · [Electron](ui/electron/main.cjs) · [ArkUI](ui/harmony/entry/src/main/ets/pages/SearchPanel.ets)

五端均从同一个 `#[uniffi::export] impl Session` 生成。Swift 和 Kotlin 消费原生流，Web 使用 Wasm Worker，Electron 使用生成的 N-API preload，HarmonyOS 使用生成的 ArkTS 和 OHOS Node-API。详细命令、构建机要求、生成器版本与验证范围见[平台说明](docs/platforms.md)。
