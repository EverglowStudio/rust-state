# 从一条草稿保存规则开始

在仓库根目录运行[独立草稿示例](../consumers/autosave)。安装仓库指定的 Rust 1.98.0 后，这两条命令可以离线执行。

```sh
cargo run --locked --offline --manifest-path consumers/autosave/Cargo.toml
cargo test --locked --offline --manifest-path consumers/autosave/Cargo.toml
```

程序输出 `save requested for revision 8 after 300 ms`。它只申请保存，未写入磁盘。

1. [调用方](../consumers/autosave/src/main.rs)发送修订号 8。[Draft](../consumers/autosave/src/lib.rs) 实现 `Feature`，在同步的 `reduce` 中调用 `run_latest` 请求等待 300 毫秒。
2. 调用方从 `Effect::Run` 取得任务号与时长。示例用 `dispatch_at` 直接推进时间，交回同一任务号的 `Input::Receive`。真实的计时器到期后也这样回复。`send` 和 `receive` 沿用上次的时间。
3. 得到的 `Transition` 包含视图 8 和 `SaveRequested` 事实。若期间又有编辑，旧计时器先被取消。即使回复迟到也不会触发保存。

## 只测试规则

下面的测试可放进 `consumers/autosave/tests/`。它独立断言预期状态、工作、视图和事实，逻辑时钟无需等待。`finish` 还会检查所有工作是否已结束。

```rust
use autosave_consumer::{Draft, SaveRequested, WaitMs};
use rust_state::TestStore;

#[test]
fn save_after_idle() {
    let mut store = TestStore::new(Draft::default(), 0);
    let id = store.send(8, |e| {
        e.state.revision = 8;
        *e.view = 8;
        e.run_latest(|s| &mut s.pending, WaitMs(300))
    });
    store.advance_ms(300);
    store.receive(id, (), |e| {
        e.state.pending = None;
        e.fact(SaveRequested { revision: 8, idle_ms: 300 });
    });
    store.finish();
}
```

[完整测试](../consumers/autosave/src/lib.rs)还会在第 120 毫秒再次编辑、注入旧回复，再在第 420 毫秒检查新修订。两个草稿的任务编号可以相同，回复只能送回发出工作的 Store。

`e.run_latest` 按预期状态里的槽位断言旧任务取消和新任务启动，返回新编号。`e.cancel_slot` 要求槽位有任务且确实取消。再次取消应无变化时用 `|_| {}`。正常回包仍须显式清空槽位。`e.now_ms()` 读取由测试推进的时间。

需要同时验证回放时，用 `TestStore::record` 包住同样的断言。闭包结束时自动检查未完成任务。超出步数上限会立即报告所在步骤，保证测试的所有输入都能回放。需要在内存中滚动保留最近几步时用 `Recorder`。这两种测试入口只限制步骤数，持久化合成录制使用双预算的 `QaRecorder`。只给录制使用可公开的测试数据。

```rust
use autosave_consumer::{Draft, SaveRequested, WaitMs};
use rust_state::TestStore;
use std::num::NonZeroUsize;

let tape = TestStore::record(Draft::default(), 0, NonZeroUsize::new(3).unwrap(), |s| {
    let mut edit = |revision| s.send(revision, |e| {
        e.state.revision = revision;
        *e.view = revision;
        e.run_latest(|s| &mut s.pending, WaitMs(300))
    });
    edit(7);
    let latest = edit(8);
    s.advance_ms(300);
    s.receive(latest, (), |e| {
        e.state.pending = None;
        e.fact(SaveRequested { revision: 8, idle_ms: 300 });
    });
});
assert_eq!(tape.steps(), 3);
assert_eq!(tape.replay().unwrap().revision, 8);
```

[双通道测试](../tests/parallel.rs)在同一状态中管理两个任务。将回复错投给另一个通道时，`accepts` 拒绝它，原任务继续等待。手动控制执行时，`Recorder` 也支持 `send` 和 `receive`。

## 接入自己的 Cargo 项目

在项目内固定完整 Git 提交号。将草稿规则换成自己的 `Feature`，代码中使用 `rust_state`。默认功能没有普通依赖。

```sh
url=https://github.com/EverglowStudio/rust-state.git
rev=$(git ls-remote "$url" refs/heads/main | cut -f1)
cargo add rust-state --git "$url" --rev "$rev"
```

| 需求 | 入口 | 完成条件 |
| --- | --- | --- |
| 自己控制输入和回复 | [Store](../consumers/autosave/src/main.rs) | 每次输入产生一次转换，调用方执行效果 |
| 同一次异步调用里串行写入、读回 | [run_operation](../demo/examples/operation.rs) | 调用方的执行器得到终态结果，工作全部结清 |
| 多人共享进行中的工作 | 启用 `runtime` 后使用 [Calls](../tests/in_flight.rs) | 首个结果或最后一人退出时结算一次 |
| 多次提交、取消与跨端订阅 | 启用 `runtime` 后使用 [Engine](../src/runtime/mod.rs) | 提交确认接纳，业务结果通过快照流返回。退出时关闭会话 |
| 测试、回放、打点 | [TestStore、Recording 和 Metrics](design.md) | 最终无在途任务，离线回放只校验决策 |

`serde` 可以独立开启，为转换和内存断言提供序列化支持。业务类型需自行实现相应的序列化与反序列化。`runtime` 提供共享调用和异步会话。异步录制需要 `--features runtime,qa`，其中 `qa` 会开启 `serde`。

使用 `Engine` 或 `Calls` 的业务代码可以从 `rust_state` 导入签名所需的 `ActorError`、`BoxStream`、`BoxFuture`、`SendOutsideWasm` 和 `SyncOutsideWasm`。只有直接使用运行时计时器等其他能力时才需要额外声明 `rust-runtime`，请沿用[根清单](../Cargo.toml)中的 Git 地址和提交号。在最终应用中用 `cargo tree --locked -e normal -i rust-runtime` 确认调用方、状态层与 UniFFI 共享一份运行时。

## 等待结果和退出

- `Feature::expected` 从工作提取最小匹配凭据。`accepts` 对照任务号、凭据、当前归属与回复检查身份和类别。错误宿主回复保留原任务。一次性 Future 已经结束时，通过 `on_driver_failure` 给出一次独立终态，或停止实例。
- `dispatch().await` 给出本次决定。读取 `admission`、`facts` 和修订，等待长期结果时用快照。`try_dispatch` 满时返回输入。放弃已进队的票据只放弃本次等待。
- `Engine::observe().await` 同时取首帧和事件游标。落后后用同一入口重置。`view_revision` 与事件序号可以不同。只读页面可用 `updates()`。共享窗口中的一个读者退出时保留其余读者。
- 宿主重连先读 `pending()` 和 `unacknowledged()`。用完整 `TaskRef` 重查处置，资源已由接收方接管后再确认。退出时 `begin_close` 冻结普通输入，按业务顺序清理，最后等待关闭报告。完整契约见[设计说明](design.md#actor取消与关闭)。

## 四个可改写的例子

每个例子包含成功和失败或中断路径。执行 `cargo run --locked --features runtime --example 名称`。入口和独立断言都在源码内。

| 名称 | 正常路径 | 故障或中断 |
| --- | --- | --- |
| [serial_write](../examples/serial_write.rs) | 写入后先按原命令号核实，再允许下一次写 | 回执丢失时保留未知结果，不能用新号重复提交 |
| [shared_request](../examples/shared_request.rs) | 两个等待者取同一结果 | 首次轮询前放弃一位，剩余工作在末位退出后释放 |
| [host_lease](../examples/host_lease.rs) | 宿主释放一次，确认后回收回执 | 错会话、错世代、错租约和丢回执重交 |
| [lagging_reader](../examples/lagging_reader.rs) | 快读者逐步合并行变化 | 慢读者看到缺口后从权威列表和游标重置 |

测试小规则先用 `TestStore` 做完整预期。大场景用 [Scenario](../tests/scenarios.rs) 逐个点名字段或明确省略，保留对工作、准入和清理的检查。`finish_prefix` 要写出确切的活动号与排空号。使用 [ManualClock](../tests/driver_contracts/timers.rs) 同时控制采样与唤醒，绝对到期时间和命令身份仍由业务入口注入。

## 运行异步搜索和回放

[搜索示例](../demo/Cargo.toml)有独立的工作区与锁文件，使用同一仓库内的状态库。第一次构建需要联网获取依赖。在仓库根目录执行以下命令。

```sh
cargo run --locked --manifest-path demo/Cargo.toml --example session
cargo run --locked --manifest-path demo/Cargo.toml --example operation
tools/check.sh
```

合成目录有 45 个候选，其中编号 20 的记录已删除。每页取 20 个候选，三页累计显示 **19、39、44 行**。三次有效请求各有一个开始事件和一个结果事件。指标默认关闭，示例显式开启后只读出本地事件。

```sh
dir=$(mktemp -d)
cargo run --locked --manifest-path demo/Cargo.toml --features qa --example replay -- record "$dir/qa.rsta"
cargo run --locked --manifest-path demo/Cargo.toml --features qa --example replay -- inspect "$dir/qa.rsta"
cargo run --locked --manifest-path demo/Cargo.toml --features qa --example replay -- verify "$dir/qa.rsta"
```

`inspect` 显示步骤、接纳结果和计数。`record` 和 `verify` 都应输出 `replayed 7 steps, 44 rows`。只有录制命令启动 Actor。验证命令从检查点重算决策，不执行请求，也不写入打点队列。录制文件包含原始输入和状态，只能使用可信的合成数据。

用 `Engine::record(initial, driver, mode, limits)` 创建异步录制会话。传入 `QaMode::Full` 或 `QaMode::Compact`，用 `QaLimits::new(frames, bytes)` 设定保留窗口的帧数和编码字节上限。要验证完整流程，等业务任务全部结清后调用 `engine.finish_recording().await?`。只有一个调用方能拿到 `Some(tape)`，用 `tape.replay()?` 验证。未开启录制或已领取时返回 `None`。若提前关闭时仍有任务，完整验证会返回 `Unfinished`。只想查看中断前的状态时，显式调用 `tape.replay_prefix(active, draining)?` 并列出预期的活动任务号和排空任务号。两种方法都会检查每个已录步骤，均不会重启任务。异常关闭会返回错误。详见[收尾与回放](design.md#打点与回放的边界)。

[检查脚本](../tools/check.sh)覆盖默认、`serde`、`runtime`、全功能、独立消费者和搜索示例。安装 Wasm 目标后也可单独检查两个工作区。

```sh
rustup target add wasm32-unknown-unknown
cargo check --locked --all-features --target wasm32-unknown-unknown
cargo check --locked --manifest-path demo/Cargo.toml --target wasm32-unknown-unknown
```

[五端示例与构建要求](platforms.md) · [设计取舍](design.md) · [参考实现](evidence.md)

## 从同一份规则切到异步驱动

[双面板例子](../tests/parallel.rs)的规则保持不变。先把外部请求表示成 `Fetch`，用 `TestStore::record` 逐步核对动作、任务、事实与指标。再用 `Engine::record` 接入异步函数，两个读取者看到同一份值，只有一个实时指标。示例还会检查关闭后未返回的请求已释放，回放没有再次投递指标。

```sh
cargo test --locked --features runtime --test parallel
cargo run --locked --manifest-path demo/Cargo.toml --example session
```

在线使用 `Engine::start`，仅对受控合成输入开启录制。`Fact` 表达单步业务事实，例如保存已确认。规则可以据此导出白名单指标，手动驱动的父级也可以据此路由。需要下次启动仍能找回的确认结果应写入持久回执。
