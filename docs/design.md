# 一个 Rust 内核如何服务五端 UI

**会话是所有权边界，`Input` 是唯一的决策入口，`Transition` 是每次处理的完整结果。** 业务状态归 Rust。各端保留键盘焦点、尚未提交的草稿、滚动位置和渲染生命周期。一个账号或页面开多少个会话由产品决定，多个订阅者可共享同一个会话。

## 设计取舍

| 设计目标 | 本仓实现 | 选择依据 |
| --- | --- | --- |
| `Machine`、命令与 `Published<View>` | [Feature 和 Store](../src/lib.rs)、[Engine 和 Published](../runtime/src/lib.rs) | 保留统一的任务登记和回复校验。纯内核与异步运行时分为两个包，测试、回放和指标共用核心类型 |
| 类 TCA 的 Action | `Input::Send(Intent)` 表示 UI、推送等主动输入，`Input::Receive { id, reply }` 表示执行器结果 | 平台只获得具体的 `Intent`。任务编号由内核分配，平台不能伪造执行结果 |
| 视图、命令和事实的逐步断言 | `TestStore` 同时断言完整状态、接纳判定、命令顺序、事实、视图和指标 | 丢失候选、错算偏移和重复上报都能定位到出错的那一步 |
| 录制窗口与检查点 | 容量满时把移出帧的完整步后状态提升为新检查点 | 即使最早保留的输入是回包，也知道此前发出的任务和时间。缺失帧会报错 |
| 打点与耗时 | 有效请求从意图和 `Run` 识别，结果由 `Fact` 确认。纯映射产出低基数事件 | 重试、加载下一页、获取候选失败和补全失败可以分开统计。仅实时执行器采集 |
| 薄 UniFFI 门面 | 同一份 `Session` 导出到 Swift、Kotlin、Wasm、Electron N-API、ArkTS | 使用 fork 的 Actor、托管任务、计时器和 Stream 生命周期。各端无需实现第二套搜索协调逻辑 |

## 一步决策经过哪里

```mermaid
flowchart LR
    UI[五端 UI] -->|dispatch Intent| A[UniFFI Actor]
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
- [19 步宿主对照](../demo/tests/host_trace.rs)保留原始夹具。原宿主的同一个按钮在失败时表示重试，因此测试把这一点击翻译为 `Retry`。第 4、17 步的旧回复被忽略，合计 7 个发起事件、5 个结果事件。

## Actor、取消与关闭

[`Engine<S>`](../runtime/src/lib.rs) 在 fork 的当前执行环境里调用 `actor::start`。原生导出的异步构造器进入共享 Tokio 环境，Wasm 使用当前 JS 实例。Rust 直接调用时需在活跃的运行时内启动。每个会话都有一个容量为 32 的邮箱，不创建额外线程池或每会话 runtime。

- `dispatch` 等待 Actor 确认处理，耗时 I/O 在 `ActorContext::spawn` 中执行。`ManagedContext::send` 把一次性结果重新送回相同的写入者。driver 创建 Future 的过程必须快速，耗时工作放在 Future 中。
- 单个任务持有 `CancellationToken`。替换查询时丢弃旧 Future，会话关闭同时监听 `managed.cancelled()`。已送入邮箱的迟到结果仍由 `Store` 判断。终态回包违反协议时，运行时让流报错并停止会话，防止永远 pending。预期内的网络或业务失败应返回合法的 `Reply::Failed`。
- `updates()` 创建独立的 watch 读取位置，第一次拉取给当时的最新值，后续只发变化。`snapshot()` 供一次性读取。视图是值快照，平台无需在“读现值”和“开始订阅”之间处理漏帧。
- 取消订阅只影响该读者。`shutdown()` 可以重复调用，等待 Actor 与托管任务释放。关闭后 `snapshot()` 为空，流自然结束，写入被拒绝。异常退出通过 `Result` 传递一次错误。最后一个应用句柄释放时也会请求关闭。

## 一个操作、一个窗口，还是一次纯转换

| 需求 | 入口 | 何时算完成 |
| --- | --- | --- |
| 同步决策或已有外部执行器 | `Store::send / receive` | 本次转换已经产生，可读取有序命令、事实和投影 |
| 单次保存、读取核验等串行工作 | [run_operation](../src/operation.rs) | 所有工作已经回包，最后一个转换给出 `Some(result)` 且不再发工作 |
| 多人等同一项工作 | [InFlight](../runtime/src/in_flight.rs) | 首次完成或最后一人退出时，业务向原来的 Store 提交一次终态 |
| 搜索等可以反复操作的会话 | `Engine::dispatch / updates` | dispatch 返回表示意图已处理，结果通过快照流到达 |

[运行单次操作示例](../demo/examples/operation.rs)时，参数依次是发起意图、分派函数、调用内的 I/O 资源、处理工作的异步闭包、每步检查调用是否仍有效并收集指标的闭包。每个接纳步骤都调用一次，包括没有产生指标的步骤。生产分派到 Store，合成 QA 可替换为 Recorder。处理每个工作时将资源连同回复一同交回，框架只把回复分派给内核。可直接传入带所有权的资源或传入可变引用。附件等大对象不必复制或进入可录制的状态。普通业务失败使用 Reply 推进状态机，执行环境已无法继续时才从驱动或每步守卫返回错误。调用者取消等待不会撤销已提交的外部事务。

短操作每步只允许一个后继 Run 或一个终态结果。需要长订阅或后台并发任务时使用 Engine。单个 Feature 中要替换同类工作时可调用 `cx.run_latest(&mut self.pending, work)`，旧任务先失效再启动新任务。完成回包后由 Feature 清空 pending。多个独立工作分别持有自己的槽，不能把一个 Store 的任务号交给另一个 Store。

## 多个调用者等待同一项工作

以群邀请为例，业务先按群和收件人集合判断两次调用能否共享。新的邀请产生 `Run`，相同的邀请产生带原任务号的加入事实，冲突由业务拒绝。[受控测试](../runtime/tests/in_flight.rs)演示了原错误传递、独立退出和嵌套等待。

1. 将 `InFlight<Result<T, E>>` 与 Store 放在同一把锁下。处理 `Run` 时调用 `jobs.start(id, future)`，处理加入事实时调用 `jobs.join(id)`。两者都返回一张票据，登记时不执行请求。
2. 解锁后立即用 `ticket.wait(callback)` 构造等待，再进入 `await` 或 `select!`。即使还未轮询就放弃等待，回调也会收到 `None`。每个继续等待的调用者都能拿到同一份成功值或原始错误。
3. 回调重新取得锁，先核对所属账号和 Store，再调用 `jobs.settle(id, result)`。只有它返回 `true` 时才提交终态。传入 `Some(&result)` 时提交完成回复，传入 `None` 时提交可回放的取消意图。提交后再解锁，避免新调用加入已结算的任务。

注册表只保留弱引用。最后一个等待者在锁外释放工作，已经送达服务端的写入仍可能生效。共享等待不会自动重试写入。

## 像 TCA 一样验证

`TestStore::new` 接收初始状态和独立写出的初始视图。每步只编辑预期中有变化的字段。`run` 先核对下一条工作的类型和参数，再给出本次实际分配的任务号。返回这个编号即可在后续步骤明确交付回包。省略的命令、事实和指标都必须为空，省略的状态或视图字段必须不变。测试不会自动执行 I/O。

用 `advance_ms(delta)` 推进逻辑时间并取得新的毫秒值。用 `late` 断言已取消或已完成的回复，`unknown_task` 断言从未分配的任务，`invalid_reply` 断言活动任务拒绝了内容不合约的回复。这些断言都检查没有副作用。失败报告指出步骤、类别与输出位置，业务载荷无须实现 Debug。

```rust
use rust_state_core::TestStore;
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

`advance_ms` 只推进测试时钟。`late` 和 `reject` 还要求任务集合与视图不变。`finish` 检查在途任务为零，漏掉 `finish` 会导致测试失败。

[完整用例](../demo/tests/search.rs)涵盖取消、重复回包、错误阶段、乱序行、首次获取失败、首批补全失败和负向断言。[运行时测试](../demo/tests/session.rs)另行覆盖真实任务释放、慢读者、末个所有者释放、关闭竞态和异常终止。

## 打点与回放的边界

| 维度 | 实时指标 | QA 录制 |
| --- | --- | --- |
| 入口 | `enable_metrics(true)` 后，唯一采集者读取 `drain_metrics()` | Rust 显式调用 `Engine::record` 或 `Session::record_for_qa` |
| 数据 | `Metric { kind, latency }`，固定 8 种事件和 5 个可选耗时桶 | 原始输入、逻辑时间、判定、命令、事实、视图、指标、完整私有状态和任务表 |
| 容量 | 每会话 64 条，满时移除最旧一条，`dropped` 累计丢弃数 | 调用者指定非零帧数。滚动窗口另保留一个完整检查点 |
| 生命周期 | 默认关闭。撤回授权清空未读队列和丢弃数。读取为破坏性操作 | 随写入者停止交付一次。无 FFI 导出，业务会话默认不录制 |
| 副作用 | 示例仅提供本地批次，上传与授权由产品负责 | 离线重算只比较，不重新发任务、不采集指标 |

开始事件要求意图实际发出了工作。结果事件区分无候选、补全后为空、有结果、候选请求失败、补全失败。耗时从本次有效的 `Start`、`More` 或 `Retry` 到结果确认，第一屏包含取候选及补全两段。区间为 `[0,50)`、`[50,200)`、`[200,1000)`、`[1000,5000)`、`[5000,+∞)` 毫秒。端上的实际绘制耗时需在 UI 单独测量。搜索词、标题、ID 和原始错误均不进入示例指标。

[回放格式 v2](../src/replay.rs)的检查点保留状态、序号、上次接纳时间、已分配的最大任务号和活动任务集合。`checkpoint_seq()` 标记窗口起点，`steps()` 返回保留帧数。

| 问题 | 只需要的调用 |
| --- | --- |
| 回放后是什么状态 | `replay()` 执行一次完整校验并返回终态，无需先 verify |
| 只检查正确性 | `verify()` 校验完成性并丢弃私有终态 |
| 录制在任务未完成时被中断 | `replay_prefix()` 仅放宽收尾时仍有任务的限制 |
| 哪一步发起、取消或产生了输出 | `trace()` 查看输入类别、接纳与计数，不执行代码，也不验证可信度 |
| 哪些步骤产生了哪些指标 | `metrics()` 按录制顺序返回步骤和只读指标，不触发实时队列 |
| 必须检查原始输入和输出 | 仅可信 QA 使用 `transitions()`，不得导出到产品统计 |

严格校验与两种回放均返回 `Divergence`，包含首个偏差和结构路径，如 `transition.metrics[0]`。状态、视图和动态键停在业务值边界。指标与实时批次比较时要考虑授权窗口、录制截断和两边的容量。原始录制始终按敏感数据处理。

录制按帧数限制，单帧大小随业务状态增长。仅在可信合成数据上开启。新的搜索业务规则使用 `demo.search/v2`，不读取旧版轨迹。若产品需要线上诊断，单独定义低基数字段和授权范围，避免上传录制文件。

## 集成到产品


在新仓接入时，先选一个有乱序或重试的场景，写出期望转换，再接入受控驱动。用同样的驱动录制合成用例，销毁外部资源后验证离线回放。最后接入具体的 UniFFI 对象、状态流与生命周期，分别检查宿主取消和账号退出。主机订阅可以跳过快照，按业务事实统计的指标应在每次实时转换时产生。
