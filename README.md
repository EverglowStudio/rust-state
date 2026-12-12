# rust-state-core

五端共用同一套 Rust 状态机。UI 提交 `Intent`，Rust 串行处理输入、执行异步工作，把带版本的只读快照交给各平台。一次决策产生一份 `Transition`，测试、打点和回放都能逐步检查它。

[设计与取舍](docs/design.md) · [五端调用与构建](docs/platforms.md) · [调研依据](docs/evidence.md) · [TCA 式测试](demo/tests/search.rs) · [真实 Actor 回放](demo/examples/replay.rs)

## 先跑搜索

仓库固定 Rust 1.98.0。以下命令在仓库根目录执行。首次构建需要获取 [EverglowStudio/uniffi-rs](https://github.com/EverglowStudio/uniffi-rs/tree/9339bfdc850109c685f5c5e17119800fa07288fb) 及其依赖。

```sh
cargo run --locked -p search-demo --example session
tools/check.sh
```

合成目录有 45 个候选，编号 20 的记录已删除。每次取 20 个候选，三页累计显示 **19、39、44 行**。三次有效请求各有一个开始事件和一个结果事件。指标默认关闭，示例显式开启并读出本地事件，未接入线上统计。

```sh
dir=$(mktemp -d)
cargo run --locked -p search-demo --example replay -- record "$dir/qa.json"
cargo run --locked -p search-demo --example replay -- verify "$dir/qa.json"
```

两次验证都应输出 `replayed 7 steps, 44 rows`。只有录制命令启动 Actor。验证命令从检查点重算决策，不执行请求，也不写入打点队列。文件包含原始输入和状态，只可用于可信的合成 QA 数据。

## 在其他仓库复用

| 所需能力 | 引入的包 | 业务仓负责 |
| --- | --- | --- |
| 纯状态转换、虚拟时间、穷尽断言、内存回放、指标缓冲 | [rust-state-core](src/lib.rs)，默认零第三方依赖 | 定义 `Feature`，按需开启 `serde` |
| 共享异步运行时、任务取消、快照订阅、指标收集和 QA 录制 | [rust-state-uniffi](runtime/src/lib.rs) | 把仓库或 SDK 封装为 `Work → Future<Reply>`，导出具体会话和 DTO |
| 一份完整接线示例 | [search-demo](demo/src/session.rs) | 参考搜索流程，业务仓无需依赖这个包 |

并列目录的消费项目可以使用以下清单。团队共享时可将前两个路径改成同一 Git 地址和固定的 `rev`。只用同步内核的项目只需第一行依赖。

```toml
[dependencies]
rust-state-core = { path = "../rust-state-core", features = ["serde"] }
rust-state-uniffi = { path = "../rust-state-core/runtime" }
uniffi = { git = "https://github.com/EverglowStudio/uniffi-rs.git", rev = "9339bfdc850109c685f5c5e17119800fa07288fb", default-features = false, features = ["macro-scaffolding", "async-runtime", "default-async-runtime-tokio", "wasm-unstable-single-threaded"] }
```

若消费仓已把同一提交检出到 `uniffi-rs/`，保留自己的 `uniffi` 路径依赖，在**最外层工作区**加下列配置。用 `cargo tree -i uniffi_core` 确认整个应用解析到同一份运行时。

```toml
[patch."https://github.com/EverglowStudio/uniffi-rs.git"]
uniffi = { path = "uniffi-rs/uniffi" }
```

[独立草稿防抖消费者](consumers/autosave/src/lib.rs)演示了只依赖根库的另一种业务。运行 `cargo test --locked --offline --manifest-path consumers/autosave/Cargo.toml` 即可验证取消、迟到计时器和保存请求。通用库和消费者均不依赖相邻工作目录。

## 各端入口

[SwiftUI](ui/apple/SearchPanel.swift) · [Compose](ui/android/SearchPanel.kt) · [React Worker](ui/web/src/worker.ts) · [Electron](ui/electron/main.cjs) · [ArkUI](ui/harmony/entry/src/main/ets/pages/SearchPanel.ets)

五端均从同一个 `#[uniffi::export] impl Session` 生成。Swift 和 Kotlin 消费原生流，Web 使用 Wasm Worker，Electron 使用生成的 N-API preload，HarmonyOS 使用生成的 ArkTS 和 OHOS Node-API。详细命令、构建机要求、ArkTS 生成器补丁与验证范围见[平台说明](docs/platforms.md)。
