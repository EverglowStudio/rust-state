# 一个 Rust 内核如何服务五端 UI

**会话是所有权边界，`Input` 是唯一的决策入口，`Transition` 是每次处理的完整结果。** 业务状态归 Rust。各端保留键盘焦点、尚未提交的草稿、滚动位置和渲染生命周期。一个账号或页面开多少个会话由产品决定，多个订阅者可共享同一个会话。

## 设计取舍

| 设计目标 | 本仓实现 | 选择依据 |
| --- | --- | --- |
| 同步决策与异步发布 | [Feature 和 Store](../src/lib.rs)、[Engine 和 Published](../src/runtime/mod.rs) | 保留统一的任务登记和回复校验。同一包默认提供纯内核，`runtime` 功能开启执行和订阅，`serde` 可独立开启 |
| 类 TCA 的 Action | `Input::Send(Intent)` 表示 UI、推送等主动输入，`Input::Receive { id, reply }` 表示执行器结果 | 平台只获得具体的 `Intent`。任务编号由内核分配，平台不能伪造执行结果 |
| 视图、命令和事实的逐步断言 | `TestStore` 同时断言完整状态、接纳判定、命令顺序、事实、视图和指标 | 丢失候选、错算偏移和重复上报都能定位到出错的那一步 |
| 录制窗口与检查点 | 内存预期可保留步后状态。受限录制用帧数与字节上限控制窗口，滚动重建检查点 | 即使最早保留的输入是回包，也知道此前发出的任务和时间。缺失帧会报错 |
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
3. 业务用 `cx.fact(...)` 声明已确认的结果。`Store::step_at` 只做决策，`Hub` 在需要发布时由 `Feature::view` 生成步后视图，`Feature::metrics` 读取输入、步后状态和 `Step` 产生指标。`Transition` 持有原输入、`Step { seq, time_ms, admission, effects, facts }`、`view` 和 `metrics`。实时路径不复制整份私有状态。
4. 实时写入者只收集一次指标。视图发生变化才递增 `revision` 并发布，随后按顺序处理取消和启动。测试、回放和运行时经同一个 `step_at` 提交，没有执行器或埋点 SDK。

`Applied` 表示输入通过通用校验并进入业务规则。加载期间再按一次“加载更多”可以被业务忽略，这一步没有 `Run`，因此不会生成开始事件。获取候选后立即进入补全时，用户看到的 `pending` 仍为真，`seq` 递增，`revision` 不变。订阅可以合并中间帧，统计和录制不能从 UI 的收帧数推断。

## 订阅所有权

并发读用 `Subscriptions`，完整键包括资源和参数版本。独占来源用 `ExclusiveSubscriptions`，以稳定资源为键，期望的参数版本为值。相同键和值保留原代次。变更会立即让旧代次失效，仅发一次停止。所有者在实际释放后调用 `drained`，由其返回等待期间最后一次请求的新代次。取消等待不重启，迟到或重复确认返回 `StaleDrain`，其他键可独立运行。清理失败要交给关闭报告，不能提前确认。

### 从有序行生成一次差分

生产者为每个不可变快照建立一次 [IndexedRows](../src/list.rs)。先校验会话、作用域、世代和连续修订，再用 `segments` 比较前后两版。只有身份相同、内容相同的行能引用旧位置，新值借用当前快照。顺序只取自输入，哈希表只用于按键查找。相同键出现两次时拒绝整批，首帧也检查。

接收外部编辑时使用 `Delta::apply` 或 `Delta::segments`。旧修订重发无副作用，错代、缺口和畸形编辑不会污染显示列表。订阅者丢帧时用权威重置恢复。[小模型](../tests/list.rs)对三个键、两种值的 79 个有序子集做两两组合，同时核对两种计划和独立结果。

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

[Engine](../src/runtime/engine.rs) 在 [rust-runtime Actor](https://github.com/EverglowStudio/rust-runtime/blob/6de651651396ddaefcdfbb7b460ca4f1bb23cb96/src/actor/mod.rs) 内独占一个 [Hub](../src/hub.rs)。普通调用者轮询 Future，即可在[原生线程](../tests/lookup.rs)等待结果。Wasm 使用当前 JS 实例。每个会话默认有 32 个邮箱槽。通过 `builder` 设置容量、时钟、事实日志、宿主策略和提交观察器。`from_store` 保留已有状态、时间和任务号上界，拒绝没有执行者的在途或排空检查点。

| 操作 | 确认的边界 | 故障处置 |
| --- | --- | --- |
| `dispatch`、`try_dispatch` | 前者等待该次处理决定，后者仅保证入队。票据的 `wait` 返回该次决定 | 满或关闭的非阻塞入队返回原意图。放弃等待不会撤回已经提交的写 |
| `request` | 观察器发布完本步后，在同一写入回合取应答和回执表 | 回调只做短同步读取，不能回送给自身或发起 I/O |
| `observe` | 在一个写入回合取首帧、事件游标、后续快照流和可选事件流 | `Event::Gap` 后重新 `observe`。仅需最新值可用 `updates`。视图不变时仍可产生多条事实 |
| `external`、`pending`、`complete` | `TaskRef` 同时检查会话、世代和任务。合法完成占用原槽，直到 `acknowledge` | 宿主可纠正错配。重交相同回复返回 Duplicate，替换内容返回 Conflict。未接收的产物由创建者处理 |
| `begin_close`、`cleanup`、`CloseHandle::wait` | 写入者拒绝包括已排队的普通业务，继续接收清理和回执。产品送完清理输入再等待统一报告 | 只取消等待不会取消关闭。`shutdown` 直接取消并等待托管任务，未确认的外部资源必须另行核对 |

**容量。** `reserve_host` 给出意图和清理所需的新增槽数。`reserve_followups` 分别声明宿主回复的增量和私有 Future 的预留。一次性 Future 启动前就占好自己的额度。可重交的宿主回复遇到 Busy 仍持有原号，先确认已接管的回执，或完成可释放容量的操作，再重交。只撤回和排空的输入应声明零增量。产品须为合法的第一步和后继步骤留足空间。若适配器低报额度导致实际结果超限，写入者在对外发布之前停止并保留上一份待办。见[容量与锁外析构](../tests/driver_contracts/host.rs)。

**一次性结果。** 驱动在写入者内同步构造 Future，真正 I/O 在托管工作中执行。取消先使旧号失效，再通知令牌。合法业务失败也要满足回执契约。执行中断或非法回执只允许通过 `on_driver_failure` 构造一次独立的终结回复。缺少恢复策略或恢复也失败时，停止写入并保留首个驱动故障。比较[可纠正宿主](../examples/host_lease.rs)和[一次性执行者](../tests/driver_contracts.rs)。

**资源。** `pending` 只列仍能接受回复的任务。`cx.drain` 撤回并保留清理责任，资源所有者确认真实释放后才提交 `cx.drained`。清理失败需保留责任人。最后一个 Engine 句柄释放会请求取消，显式退出仍须核对 `CloseReport` 的执行结果、取消数、排空数、未完成与未确认数。默认清除最终视图，仅在允许最终公开值超过写入者寿命时设置 `retain_terminal_view`。

关闭可能到达已发布但执行器还没登记驱动的窗口。此时停止构造同一步后续工作，撤销本项和该批余下的内部工作，保留已提交的录制前缀。调用者收到取消，关闭报告列出实际撤销数。非主动关闭引起的登记失败仍记执行故障。参见[单任务录制](../tests/lookup.rs)和[同批两任务](../tests/driver_contracts/live.rs)。

## 一个操作、一个窗口，还是一次纯转换

| 需求 | 入口 | 何时算完成 |
| --- | --- | --- |
| 同步决策或已有外部执行器 | `Store::send / receive` | 本次转换已经产生，可读取有序命令、事实和投影 |
| 单次保存、读取核验等串行工作 | [run_operation](../src/operation.rs) | 所有工作已经回包，最后一步返回 `Finish(result)` 并通过授权检查 |
| 多人等同一项工作 | [Calls](../src/runtime/in_flight.rs) | 首次完成或最后一人退出时，业务向原来的 Store 提交一次终态 |
| 搜索等可以反复操作的会话 | `Engine::dispatch / updates` | dispatch 返回表示意图已处理，结果通过快照流到达 |

[运行单次操作示例](../demo/examples/operation.rs)时，依次传入业务规则初始值、意图、私有 I/O 资源、异步驱动、时钟与指标许可采样、同步授权检查和提交回调。授权检查覆盖所有接纳步骤，包括终态和没有指标的步骤。提交回调只读访问本次决策，合成 QA 可把同一输入交给独立 QaRecorder 核对轨迹。处理每个工作时将资源连同回复一同交回，框架只把回复分派给内核。可直接传入带所有权的资源或传入可变引用。附件等大对象不必复制或进入可录制的状态。普通业务失败使用 Reply 推进状态机，执行环境已无法继续时才从驱动或每步守卫返回错误。调用者取消等待不会撤销已提交的外部事务。

串行规则实现 `Operation`，每步只能返回 `Continue(work)` 或 `Finish(result)`。`Serial::new` 让纯规则可用于 Store、Hub 和 TestStore。运行时由 `run_operation` 独占私有 Hub，每步先校验回复，再检查授权，最后才允许发布。非法回复、驱动中断或调用者撤回会释放整个操作，已执行的写入需按原命令号核对。需要替换工作或长期订阅时可用 Store 或 Engine。

[查询用例](../tests/lookup.rs)用 `cx.run_latest(&mut self.pending, work)` 先取消旧工作，再登记新工作。清空查询时调用 `cx.cancel_slot(&mut self.pending)`，重复清空不会再次取消。处理完成回复时由 Feature 把 `pending` 置为 `None`。独立工作分别持有自己的槽，任务号只能交回所属 Store。

## 多个调用者等待同一项工作

将 [Calls<S, T, P>](../src/runtime/in_flight.rs) 放在账号或会话原有的所有者下。`S` 保存可比较的纯规则，`T` 是等待者实际领取的完整结果，`P` 是私有附件。原始头像、凭证、文件句柄和执行者都保留在后两者。只在规则的输入中携带必要的合成标记或分类。

1. 实现 [CallFeature](../src/runtime/call_feature.rs)，让普通 `Feature::reduce` 委托给 `reduce_call`。`start` 只能创建一项工作或给出一个决定。`end` 只能返回终结事实。纯规则、业务执行和回放因此可以共用一条决策路径。
2. 在现有锁内检查账号、同键与参数。`call` 返回 `CallTicket`。启动者拿到 Run，加入者拿到 Join。Recheck 在等待后重读当前权限和候选。Skip 直接给值，Reject 直接返回业务错误。工作构造器和结算回调都以借用传入，未消耗的捕获物留给锁外调用方。
3. 解锁后再轮询 `ticket.wait`。即使一次也没有轮询就丢弃票据，守卫也会结算等待者。在原锁内调用 `settle`，按共享实例和编号核对。结果刚就绪尚未结算时仍能加入。首个合法结果或最后一次撤回使任务退役。已经替换的同号实例不受旧守卫影响。
4. `Settlement::Retired` 移交附件，解锁后再释放。协议错误停止准入、撤回活动号并唤醒等待者。所有者通过 `retire` 移走剩余附件，释放后再决定是否重建。协议失败不会自动重发持久写入。

可直接运行[同键共享例子](../examples/shared_request.rs)。它分别演示末位等待者退出和一次成功的共享读取。[交错用例](../tests/conformance/calls.rs)覆盖未轮询、已就绪、撤回、替换、异常准入和析构重入。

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
