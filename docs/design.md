# 一个 Rust 内核如何服务五端 UI

**会话是所有权边界，`Input` 是唯一的决策入口，`Transition` 是每次处理的完整结果。** 业务状态归 Rust。各端保留键盘焦点、尚未提交的草稿、滚动位置和渲染生命周期。一个账号或页面开多少个会话由产品决定，多个订阅者可共享同一个会话。

## 设计取舍

| 设计目标 | 本仓实现 | 选择依据 |
| --- | --- | --- |
| 同步决策与异步发布 | [Feature 和 Store](../src/lib.rs)、[Engine 和 Published](../src/runtime/mod.rs) | 保留统一的任务登记和回复校验。同一包默认提供纯内核，`runtime` 功能开启执行和订阅，`serde` 可独立开启 |
| 类 TCA 的 Action | `Input::Send(Intent)` 表示 UI、推送等主动输入，`Input::Receive { id, reply }` 表示执行器结果 | 平台只获得具体的 `Intent`。任务编号由内核分配，平台不能伪造执行结果 |
| 视图、命令和事实的逐步断言 | `TestStore` 同时断言完整状态、接纳判定、命令顺序、事实、视图和指标 | 丢失候选、错算偏移和重复上报都能定位到出错的那一步 |
| 录制窗口与检查点 | 容量满时把移出帧的完整步后状态提升为新检查点 | 即使最早保留的输入是回包，也知道此前发出的任务和时间。缺失帧会报错 |
| 打点与耗时 | 有效请求从意图和 `Run` 识别，结果由 `Fact` 确认。纯映射产出低基数事件 | 重试、加载下一页、获取候选失败和补全失败可以分开统计。仅实时执行器采集 |
| 薄 UniFFI 门面 | 同一份 `Session` 导出到 Swift、Kotlin、Wasm、Electron N-API、ArkTS | 由 `rust-runtime` 提供 Actor、托管任务和计时器，UniFFI 管理外语流句柄。各端无需实现第二套搜索协调逻辑 |

## 一步决策经过哪里

```mermaid
flowchart LR
    UI[五端 UI] -->|dispatch Intent| A[Engine / rust-runtime Actor]
    A -->|Input + time_ms| S[Store]
    S --> T[Transition]
    T -->|Run / Cancel| D[托管任务]
    D -->|Receive id + reply| A
    T -->|view 变化| W[watch + revision]
    W -->|BoxStream| UI
    T -->|白名单 metrics| M[授权的有界队列]
    T -. QA 选用 .-> R[检查点 + 逐步记录]
    R -. 仅纯计算 .-> P[离线 Store]
    X[TestStore + 虚拟时钟] --> S
```

[`Store::dispatch_at`](../src/lib.rs) 只接收明确输入和逻辑时间。处理顺序如下。

1. 分配 `seq`，检查时间、任务是否发过、是否仍在途、回包是否符合当前阶段。`UnknownTask`、`InvalidReply`、`Stale`、`TimeWentBack` 都保留序号和判定，不调用 reducer，也不产生业务命令、事实或指标。
2. 合法回包先退休任务，再执行同步的 `reduce(&Input, &mut Context)`。`cx.run(work)` 分配新编号。`cx.cancel(id)` 在通知执行器前先退休旧编号。重置业务状态不会重置编号。
3. 业务用 `cx.fact(...)` 声明已确认的结果。`Feature::view` 生成步后视图，`Feature::metrics` 读取输入、步后状态和 `Step` 产生指标。`Transition` 持有原输入、`Step { seq, time_ms, admission, effects, facts }`、`view` 和 `metrics`。实时路径不复制整份私有状态。
4. 实时写入者只收集一次指标。视图发生变化才递增 `revision` 并发布，随后按顺序处理取消和启动。测试和回放都调用同一个 `dispatch_at`，没有执行器或埋点 SDK。

`Applied` 表示输入通过通用校验并进入业务规则。加载期间再按一次“加载更多”可以被业务忽略，这一步没有 `Run`，因此不会生成开始事件。获取候选后立即进入补全时，用户看到的 `pending` 仍为真，`seq` 递增，`revision` 不变。订阅可以合并中间帧，统计和录制不能从 UI 的收帧数推断。

## 搜索实例

[业务实现](../demo/src/search.rs)以已提交的 `query`、候选、偏移、已显示行、当前阶段、发起时间和失败标记作为完整状态。真实业务可把数据源接到 [driver](../demo/src/catalog.rs)，让工作函数返回一个拥有输入的 Future。以下时间为示意值。

| seq | 输入 | 命令与状态 | 指标 | revision |
| --- | --- | --- | --- | --- |
| 1 | `Start("rust")`，0 ms | `Run(1, Fetch)`，pending | `SearchStarted` | 1 |
| 2 | `Receive(1, Candidates)`，35 ms | `Run(2, Resolve[1..20])`，pending | 无 | 1 |
| 3 | `Receive(2, Rows)`，70 ms | 显示 19 行，偏移 20 | `PageNonempty / Under200Ms` | 2 |
| 4 | `More`，80 ms | `Run(3, Resolve[21..40])` | `MoreStarted` | 3 |
| 5 | `Receive(3, Failed)`，115 ms | 保留偏移 20，允许重试 | `ResolveFailed / Under50Ms` | 4 |
| 6 | `Retry`，150 ms | `Run(4, Resolve[21..40])` | `RetryStarted` | 5 |
| 7 | 任务 3 的重复回包 | `Stale`，保留任务 4 | 无 | 5 |

- `Start` 清理旧搜索并取消在途任务。空白查询只清空结果，`Reset` 可用于换账号前清空当前会话。已提交的查询由 Rust 保留。
- `Fetch` 失败时 `Retry` 使用原查询。补全失败时 `Retry` 使用原候选区间，第一批失败也可重试。`More` 仅处理正常分页。返回行必须是当前候选区间的有序子序列。
- [19 步合成用例](../demo/tests/host_trace.rs)用同一按钮表示重试或翻页。上一次请求失败时点击会提交 `Retry`。第 4、17 步的旧回复被忽略，合计 7 个发起事件、5 个结果事件。

## Actor、取消与关闭

[`Engine<S>`](../src/runtime/mod.rs) 调用 [rust-runtime](https://github.com/EverglowStudio/rust-runtime/blob/6de651651396ddaefcdfbb7b460ca4f1bb23cb96/src/actor/mod.rs) 的 `actor::start`。原生线程可直接启动，无需先进入 Tokio。调用方仍需轮询 Future，驱动使用特定执行器时需满足其运行条件。参见[普通线程测试](../tests/lookup.rs)。Wasm 使用当前 JS 实例。每个会话有一个容量为 32 的邮箱，没有独立的线程池。

- `dispatch` 等待 Actor 确认处理，耗时 I/O 在 `ActorContext::spawn` 中执行。`ManagedContext::send` 把一次性结果重新送回相同的写入者。driver 在写入者内同步创建 Future，耗时工作必须放在 Future 中。
- 单个任务持有 `CancellationToken`。替换查询时丢弃旧 Future，会话关闭同时监听 `managed.cancelled()`。已送入邮箱的迟到结果仍由 `Store` 判断。直接驱动 `Store` 时，`accepts` 拒绝的回复不会结束任务。Engine 的工作只返回一次，若违反协议，写入者会停止，流报告 `ActorError::ExecutorStopped`。预期内的网络或业务失败应返回合法的 `Reply::Failed`。
- `updates()` 创建独立的 watch 读取位置，第一次拉取给当时的最新值，后续只发变化。`snapshot()` 供一次性读取。视图是值快照，平台无需在“读现值”和“开始订阅”之间处理漏帧。
- 取消订阅只影响该读者。`shutdown()` 可以重复调用，它取消在途工作，等待 Actor 与托管任务释放。若需要业务结果，先观察目标视图再关闭。driver 自行启动的独立后台任务需要单独管理取消与清理，丢弃驱动 Future 不一定会停止这些任务。关闭后 `snapshot()` 为空，流自然结束，写入被拒绝。异常退出通过 `Result` 传递一次错误。最后一个应用句柄释放时只发起取消，调用方需要等待清理时请显式调用 `shutdown()`。

## 一个操作、一个窗口，还是一次纯转换

| 需求 | 入口 | 何时算完成 |
| --- | --- | --- |
| 同步决策或已有外部执行器 | `Store::send / receive` | 本次转换已经产生，可读取有序命令、事实和投影 |
| 单次保存、读取核验等串行工作 | [run_operation](../src/operation.rs) | 所有工作已经回包，最后一步返回 `Finish(result)` 并通过授权检查 |
| 多人等同一项工作 | [Calls](../src/runtime/in_flight.rs) | 首次完成或最后一人退出时，业务向原来的 Store 提交一次终态 |
| 搜索等可以反复操作的会话 | `Engine::dispatch / updates` | dispatch 返回表示意图已处理，结果通过快照流到达 |

[运行单次操作示例](../demo/examples/operation.rs)时，依次传入业务规则初始值、意图、私有 I/O 资源、异步驱动、时钟与指标许可采样、同步授权检查和提交回调。授权检查覆盖所有接纳步骤，包括终态和没有指标的步骤。提交回调只读访问本次决策，合成 QA 可把同一输入交给独立 Recorder 核对轨迹。处理每个工作时将资源连同回复一同交回，框架只把回复分派给内核。可直接传入带所有权的资源或传入可变引用。附件等大对象不必复制或进入可录制的状态。普通业务失败使用 Reply 推进状态机，执行环境已无法继续时才从驱动或每步守卫返回错误。调用者取消等待不会撤销已提交的外部事务。

串行规则实现 `Operation`，每步只能返回 `Continue(work)` 或 `Finish(result)`。`Serial::new` 让纯规则可用于 Store、Hub 和 TestStore。运行时由 `run_operation` 独占私有 Hub，每步先校验回复，再检查授权，最后才允许发布。非法回复、驱动中断或调用者撤回会释放整个操作，已执行的写入需按原命令号核对。需要替换工作或长期订阅时可用 Store 或 Engine。

[查询用例](../tests/lookup.rs)用 `cx.run_latest(&mut self.pending, work)` 先取消旧工作，再登记新工作。清空查询时调用 `cx.cancel_slot(&mut self.pending)`，重复清空不会再次取消。处理完成回复时由 Feature 把 `pending` 置为 `None`。独立工作分别持有自己的槽，任务号只能交回所属 Store。

## 多个调用者等待同一项工作

把 [`Calls<S, T>`](../src/runtime/in_flight.rs) 放到会话或账号已有的锁下。它持有一个状态机、在途表和默认关闭的 64 条指标队列。`S` 定义可回放的状态，`T` 是等待者实际接收的原始结果。例如两个调用者保存同一修订时，业务按文档标识和修订号判断请求能否共享。接收者可以得到完整的 SDK 错误，回放只记录是否成功。

[受控保存测试](../tests/in_flight.rs)用一个任务号作为加入事实。这里的 `save` 是宿主提供的异步操作，`owner` 是本次会话的 `Arc<Mutex<Calls<Saves, Response>>>`。

```rust
let session = owner.clone();
let (id, wait) = owner.lock().unwrap().call(
    Intent::Save(key),
    Ok::<_, std::convert::Infallible>,
    |_, key| save(key),
    move |end| {
        session.lock().unwrap().settle(end, Response::is_ok, Intent::Withdraw);
    },
).unwrap();
let result = wait.await;
```

- **准入和登记在同一把锁下完成。** 意图只能产生单个 `Run` 或单个事实。业务将事实映射为加入的任务号或拒绝错误。只有 `Run` 才调用工作构造器，它能读取归约后的状态。构造器要立即返回，I/O 在轮询时执行。加入或拒绝时，未使用的闭包会在锁内释放。如果已有一个析构时会重入的依赖工作，像测试中的 `save` 一样把它留在锁外的 `Option` 里，只在构造器内 `take()`。
- **解锁后等待或释放。** 登记时已绑定清理，第一次轮询前退出也有效。表中只存弱引用。工作完成到重新持锁之间仍允许其他人加入。每个等待者收到同一份成功值或错误，工作本身在锁外释放。
- **回调回到原会话。** 如果账号可以更换，先在同一锁下复核登录代次，再把 `end` 交给 `settle`。框架也会核对共享工作的身份，防止旧回调清除新会话的同号任务。第一次完成映射为回复，最后一人放弃映射为撤回意图，两者只会发生一个。回复必须结束原任务，撤回必须只取消该任务，都不能启动后续工作。
- **共享工作与交付权限分别判断。** 共享保存结束后，每个调用方仍需确认会话、权限和修订号有效。框架不会重试写入，取消也不能撤回已经送达服务端的操作。

`calls.record(mode, limits)?` 仅用于可信合成 QA。它从当前 Store 建立检查点，保留在途任务、任务号和指标授权。录制器借用实际提交的转换并编码，实时队列直接收集同一次转换中的指标。`finish_recording()` 交还录制并继续使用当前状态。`is_idle()` 同时检查工作表与 Store 的活动任务。普通调用不录制，也不复制整份状态。

## 像 TCA 一样验证

`TestStore::new` 接收初始状态和独立写出的初始视图。每步只编辑预期中有变化的字段。`run` 先核对下一条工作的类型和参数，再给出本次实际分配的任务号。返回这个编号即可在后续步骤明确交付回包。省略的命令、事实和指标都必须为空，省略的状态或视图字段必须不变。测试不会自动执行 I/O。

用 `advance_ms(delta)` 推进逻辑时间并取得新的毫秒值。用 `late` 断言已取消或已完成的回复，`unknown_task` 断言从未分配的任务，`invalid_reply` 断言活动任务拒绝了内容不合约的回复。这些断言都检查没有副作用。失败报告指出步骤、类别与输出位置，接纳和效果类别会注明预期与实际变体。它不会打印业务值或任务号，业务载荷无须实现 Debug。

```rust
use rust_state::TestStore;
use search_demo::{Fact, Intent, Latency, Metric, MetricKind, Reply, Search, SearchView, Stage, Work};

let mut t = TestStore::new(Search::default(), SearchView::default());
let fetch = t.send(Intent::Start { query: "rust".into() }, |e| {
    let task = e.run(Work::Fetch("rust".into()));
    e.state.query = "rust".into();
    e.state.pending = Some((task, Stage::Fetch));
    e.view.query = "rust".into();
    e.view.pending = true;
    e.metric(Metric { kind: MetricKind::SearchStarted, latency: None });
    task
});
t.advance_ms(70);
t.receive(fetch, Reply::Candidates(vec![]), |e| {
    e.state.pending = None;
    e.view.pending = false;
    e.fact(Fact::EmptySearch);
    e.metric(Metric { kind: MetricKind::NoCandidates, latency: Some(Latency::Under200Ms) });
});
t.finish();
```

`advance_ms` 只推进测试时钟。`late`、`unknown_task` 和 `invalid_reply` 还要求任务集合与视图不变。`finish` 检查在途任务为零，漏掉 `finish` 会导致测试失败。

[完整用例](../demo/tests/search.rs)涵盖取消、重复回包、错误阶段、乱序行、首次获取失败、首批补全失败和负向断言。[运行时测试](../demo/tests/session.rs)另行覆盖真实任务释放、慢读者、末个所有者释放、关闭竞态和异常终止。

## 打点与回放的边界

| 维度 | 实时指标 | QA 录制 |
| --- | --- | --- |
| 入口 | `enable_metrics(true)` 后，唯一采集者读取 `drain_metrics()` | Rust 显式调用 `Calls::record`、`Engine::record` 或 `Session::record_for_qa` |
| 数据 | `Metric { kind, latency }`，固定 8 种事件和 5 个可选耗时桶 | Full 保存转换和完整步后状态，Compact 保存原始输入、逻辑时间及两者结果的摘要，两种模式都有完整检查点 |
| 容量 | 每会话 64 条，满时移除最旧一条，`dropped` 累计丢弃数 | 调用者指定非零帧数和字节上限，字节预算包括检查点、摘要和格式头 |
| 生命周期 | 默认关闭。撤回授权清空未读队列和丢弃数。读取为破坏性操作 | Calls 结束录制后继续工作。Engine 在 `finish_recording().await` 时关闭并交付一次。无 FFI 导出，业务会话默认不录制 |
| 副作用 | 示例仅提供本地批次，上传与授权由产品负责 | 离线重算只比较，不重新发任务、不采集指标 |

开始事件要求意图实际发出了工作。结果事件区分无候选、补全后为空、有结果、候选请求失败、补全失败。耗时从本次有效的 `Start`、`More` 或 `Retry` 到结果确认，第一屏包含取候选及补全两段。区间为 `[0,50)`、`[50,200)`、`[200,1000)`、`[1000,5000)`、`[5000,+∞)` 毫秒。端上的实际绘制耗时需在 UI 单独测量。搜索词、标题、ID 和原始错误均不进入示例指标。

启用 `runtime,qa` 后用 `Engine::record(initial, driver, mode, limits)?` 创建异步录制会话。等待目标视图后，调用 `engine.finish_recording().await?`。它先关闭会话并等待清理，再由一个调用方领取 `Some(tape)`。取消等待可以重试。已领取时返回 `None`，普通会话也返回 `None` 且保持运行。写入者异常退出时会返回错误。参见[会话测试](../tests/lookup.rs)和[录制命令](../demo/examples/replay.rs)。

`QaRecorder`、`Engine` 和 `Calls` 共用[录制窗口](../src/replay/qa.rs)与[持久化格式 v3](../src/replay/qa/wire.rs)。`QaLimits::new(frames, bytes)` 默认每 16 帧建立检查点，允许用 `checkpoint_every` 调整。达到任一上限会提前建立边界，按整段移出最老的记录。检查点保留状态、序号、上次接纳时间、已分配的最大任务号和任务表。`checkpoint_seq()` 标记窗口起点，`steps()` 返回保留帧数，`byte_len()` 等于 `to_bytes()` 的长度。预算约束保留的编码数据，进程内临时编码缓冲和业务状态另占内存。

初始检查点超限时直接拒绝开启。单帧或下一段检查点无法容纳时，录制立即丢弃窗口并停止采集。实时业务继续运行，领取时返回首次中断原因，调用者不会收到伪装成完整结果的残缺录制。参见[真实驱动的中断用例](../tests/runtime_recording.rs)。

| 问题 | 调用 |
| --- | --- |
| 如何读取文件 | `QaTape::<S>::from_bytes(bytes, limits)?` 只接受 v3，调用者也应限制文件读取量 |
| 回放后是什么状态 | `replay()` 校验每个保留步骤及检查点，确认任务全部结清并返回终态 |
| 正常关闭时仍有任务 | `replay_prefix(active, draining)` 要求两组任务号与预期完全一致 |
| 如何核对 Full 中的原始输出 | `inspect_full` 逐帧传给独立断言，`full_oracle()?.trace()` 查看输入类别、接纳与计数 |
| 如何排查 Compact 偏差 | `rerun_full(limits)` 按原输入重算，需用独立预期判断输出 |

`Recorder` 与 `TestStore::record` 是默认零依赖的内存断言工具，只按步数限制，保留类型化的私有快照。可用 `serde` 做字段级故障注入。`full_oracle()` 也可显式分配这些快照用于断言。原始录制始终按敏感数据处理，只允许可信合成数据。校验失败返回 `Divergence`，包含首个偏差和结构路径，如 `transition.metrics[0]`。状态、视图和动态键停在业务值边界。指标与实时批次比较时要考虑授权窗口、录制截断和两边的容量。

## 集成到产品

在新仓接入时，先选一个有乱序或重试的场景，写出期望转换，再接入受控驱动。用同样的驱动录制合成用例，销毁外部资源后验证离线回放。最后接入具体的 UniFFI 对象、状态流与生命周期，分别检查宿主取消和账号退出。主机订阅可以跳过快照，按业务事实统计的指标应在每次实时转换时产生。
