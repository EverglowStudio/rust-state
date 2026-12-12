# rust-state-core

让多个 Rust 产品共用一套状态管理、测试、回放与打点机制。**业务状态由各产品的 Rust 类型定义，所有平台只提交意图、观察快照。** 根库默认零第三方依赖，开启 `serde` 后可以保存和读取测试轨迹。

[设计与取舍](docs/design.md) · [五端运行方式](docs/platforms.md) · [参考源码](docs/evidence.md) · [严格测试示例](demo/tests/search.rs) · [跨仓消费者](consumers/autosave/src/lib.rs)

## 先跑一次

仓库工具链固定为 Rust 1.98.0。在仓库根目录执行以下命令。

```sh
cargo run --locked -p search-demo --example session
tools/check.sh
```

第一条命令启动真实的 Rust 会话。合成目录有 45 个候选，第 20 条已被删除，三页分别显示 **19、39、44** 条。第二条执行格式检查、Clippy、工作区测试、独立消费者测试，并通过同一个异步会话录制后离线回放。

要保留一份可检查的轨迹，使用新的输出文件名。

```sh
cargo run --locked -p search-demo --example replay -- record target/search-qa.json
cargo run --locked -p search-demo --example replay -- verify target/search-qa.json
```

录制过程输出 3 次 `PageNonempty`。验证过程只输出 `replayed 7 steps, 44 rows`。另有一份来自独立 TypeScript 宿主的 [19 步对照](demo/tests/host_trace.rs)，覆盖取消、过期应答、失败重试和换账号。两份数据都是合成样本。

## 在其他仓库使用

将下列内容放进业务仓的 `Cargo.toml`。路径以两个仓库并列放置为例，路径相对于声明它的清单。如果只需要内存中的状态、测试和回放，去掉 `features` 即可。

```toml
[dependencies]
rust-state-core = { path = "../rust-state-core", features = ["serde"] }
```

当团队准备好自己的 Git 远端后，改用 `git` 和固定的 `rev`。本仓库还没有发布到注册表。由消费仓定义 `Feature`、副作用执行器、可公开的指标和跨语言 DTO。消费仓无需引入 `search-demo`、Tokio 或 UniFFI。

```rust
use rust_state_core::{Context, Feature, Input, Store};

#[derive(Default)]
struct Counter(u32);

impl Feature for Counter {
    type Intent = ();
    type Reply = ();
    type Work = ();
    type Fact = ();
    const SCHEMA: &'static str = "counter/v1";

    fn reduce(&mut self, input: Input<(), ()>, cx: &mut Context<(), ()>) {
        if let Input::Send(()) = input {
            self.0 += 1;
            cx.fact(());
        }
    }
}

let mut store = Store::new(Counter::default());
let step = store.send(());
assert_eq!(store.state().0, 1);
assert_eq!(step.facts, [()]);
```

[独立的草稿防抖工作区](consumers/autosave/Cargo.toml) 展示了带任务的用法。编辑后等待 300 毫秒，再次编辑会取消旧计时器。测试推进虚拟时间，注入迟到的旧计时器，只允许最新修订产生保存请求。

```sh
cargo tree --offline --manifest-path consumers/autosave/Cargo.toml
cargo test --locked --offline --manifest-path consumers/autosave/Cargo.toml
```

## 从哪段代码读起

| 关注点 | 入口 | 核心约束 |
| --- | --- | --- |
| 状态与任务 | [Feature、Store、Context](src/lib.rs) | 一个写入者。先校验答复，再消费任务，最后执行纯同步转换 |
| TCA 式测试 | [TestStore](src/testing.rs) · [失败对照](tests/contracts.rs) | 每步断言完整状态、命令及事实，结束检查未完成任务 |
| 确定性回放 | [Recorder 与 Tape](src/replay.rs) · [录制程序](demo/examples/replay.rs) | 重算命令，只比较结果。没有执行器或上报接口 |
| 打点 | [有界缓冲](src/metrics.rs) · [搜索指标词表](demo/src/search.rs) | 默认关闭，可撤回，指标只从生效的业务事实产生 |
| 产品示例 | [搜索状态机](demo/src/search.rs) · [异步会话](demo/src/session.rs) · [合成数据源](demo/src/catalog.rs) | 请求、取消、分页、订阅、关闭全部由 Rust 处理 |
| 平台 | [SwiftUI](ui/apple/SearchPanel.swift) · [Compose](ui/android/SearchPanel.kt) · [React](ui/web/src/main.tsx) · [Electron](ui/electron/main.cjs) · [ArkUI](ui/harmony/SearchPanel.ets) | 原生页面示例和同一 Rust 会话，具体编译与运行范围见[验证记录](docs/platforms.md) |

## 使用边界

录制器会保存原始输入和每一步的状态，只用于可信的合成 QA 数据。业务宿主默认不会录制或发点。示例的数据源为本地模拟目录，没有连接聊天后端、落库或上传指标。移动端提供组件、绑定和验证程序，未包含签名后的整机应用。
