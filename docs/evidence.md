# 设计依据和复查入口

下表直接链接到本次本地检出的源码修订。架构选择是本仓的判断，根库不依赖这些项目。

| 参考实现 | 对本仓的影响 |
| --- | --- |
| [TDLib](https://github.com/tdlib/td/blob/ba53e6aefe05047ca11c476bfad519c5d580e7d5/td/telegram/Client.h#L87) | 用统一会话接收命令并关联结果。这个 C++ 项目提供 API 边界参照 |
| [Matrix Rust SDK](https://github.com/matrix-org/matrix-rust-sdk/blob/2eebe29c5765827b1d02c15ec23d16c3aba10d4a/crates/matrix-sdk-ui/src/timeline/mod.rs#L376) | 订阅时同时建立初始值和后续变化的读取位置，避免先读快照再订阅的间隙 |
| [Cove](https://github.com/bitcoinppl/cove/blob/1ab9d4ac648c292037170e9b116dffdf7e9cc649/rust/src/manager/cloud_backup_manager/screen/delta.rs#L10) | 快照带修订号，只有大列表确有成本时才引入 Rust 共享的增量合并逻辑 |
| [Crux](https://github.com/redbadger/crux/blob/4ef6635082e973e36ae139380f0c0e5a29f48da4/examples/counter-http/shared/src/app.rs#L67) | 纯更新和数据化命令。执行网络和存储的职责留在产品 Rust 层 |
| [Swift TCA](https://github.com/pointfreeco/swift-composable-architecture/blob/bf66bd83f3165fe4f5fdb9a6c99249276505723e/Sources/ComposableArchitecture/TestStore.swift#L570) | 沿用 send、receive、finish 的穷尽检查。此处显式注入回包，测试不启动异步任务 |
| [Rust Composable Architecture](https://github.com/jacobcxdev/rust-composable-architecture/blob/d7e125baef2547de458c04e64a9bb85cd36c3a90/Cargo.toml#L24) | 该修订要求 Rust 1.100.1，超过当前工具链的 1.98.0。借鉴测试语义，保留轻量核心 |
| [Mina 录制](https://github.com/o1-labs/mina-rust/blob/82480cd468f1963b73dc0b700161036411449e4c/crates/node/src/recorder/recorder.rs#L71) · [回放](https://github.com/o1-labs/mina-rust/blob/82480cd468f1963b73dc0b700161036411449e4c/crates/node/native/src/replay.rs#L10) | 区分根输入和可重算结果。验证时从初态重算，保留每步完整结果作为比对依据 |
| [Glean](https://github.com/mozilla/glean/blob/abfa214052dc08ae840544dc5bd9fd936e6aec94/glean-core/src/metrics/event.rs#L102) | 约束可记录字段。搜索示例将事实映射到五个固定枚举值 |
| [Mozilla application-services](https://github.com/mozilla/application-services/blob/9d84c70d326e457995981320ece6dd15dab95f50/components/fxa-client/src/state_machine/transitions.rs#L15) | 校验状态与事件搭配，区分协议不匹配和预期业务失败 |
| [Sargon](https://github.com/radixdlt/sargon/blob/063cf524fea826623ebe4bdd19448d0fb2c16662/crates/system/drivers/src/drivers/drivers.rs#L3) | 资源按实例拥有。搜索数据源独立于 reducer，根库无需知道网络与凭据 |
| [Tuist native-edges](https://github.com/tuist/native-edges/blob/e37ce76ec28ba09ab5a64542cdd77304829f7b69/core/src/bridge.rs#L1) | 以窄的 UniFFI API 生成 Swift 与 Kotlin，演示采用实例化会话 |
| [Bitwarden Wasm](https://github.com/bitwarden/sdk-internal/blob/3bc960095e35f0adfcfe4d24079a9cebe1b10481/crates/bitwarden-wasm-internal/Cargo.toml#L1) · [UniFFI](https://github.com/bitwarden/sdk-internal/blob/3bc960095e35f0adfcfe4d24079a9cebe1b10481/crates/bitwarden-uniffi/Cargo.toml#L1) | 复用业务类型，同时让 Wasm 和原生绑定各自处理宿主差异 |
| [Turmoil](https://github.com/tokio-rs/turmoil/blob/5388c6a008a2950c87f1e4f0339f5038236b9a1e/crates/turmoil/src/sim.rs#L1) | 把虚拟时间与网络故障模拟分层。当前只做受控时钟、异步会话验证，没有模拟 TCP 故障 |

## 调研结论如何落到实现


| 讨论项 | 采用方式 |
| --- | --- |
| 通用异步执行器 | 当前两种消费者只共享同步 Store。搜索实例用产品 Actor，防抖示例直接注入计时器答复，没有为异步调度增加另一套通用框架 |
| 回放容量 | 选择达到上限后拒绝导出。覆盖队首会丢掉恢复所需的活动任务和编号分配状态，缺少完整检查点时不能保证回放 |
| 打点管线 | 采用固定词表、授权开关、有界队列与丢弃计数。缺少产品方的持久化、上传、重试和留存契约时不引入 SDK |
| 多端绑定 | 使用 [UniFFI 过程宏](https://mozilla.github.io/uniffi-rs/latest/proc_macro/index.html) 生成 Swift 与 Kotlin。Rust 通过 [Tokio watch](https://docs.rs/tokio/latest/tokio/sync/watch/index.html) 发布最新值。Web 和 Electron 共用 Wasm Worker，HarmonyOS 直接走原生桥 |

## 对照样本来源

[host.json](../demo/tests/fixtures/host.json) 记录了 19 步合成的搜索事件。原始输入只含临时编号、候选总数和每页保留数量。它没有真实聊天内容。测试用连续合成 ID 构造逐行回包，逐步核对命令、偏移、数量和 UI 标志。它不能证明真实消息身份归一化、后端顺序或页面绘制完全一致。
