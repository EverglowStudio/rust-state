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
| [Glean](https://github.com/mozilla/glean/blob/abfa214052dc08ae840544dc5bd9fd936e6aec94/glean-core/src/metrics/event.rs#L102) | 约束可记录字段。搜索示例只允许三种请求事件、五种确认结果和固定耗时桶 |
| [Mozilla application-services](https://github.com/mozilla/application-services/blob/9d84c70d326e457995981320ece6dd15dab95f50/components/fxa-client/src/state_machine/transitions.rs#L15) | 校验状态与事件搭配，区分协议不匹配和预期业务失败 |
| [Sargon](https://github.com/radixdlt/sargon/blob/063cf524fea826623ebe4bdd19448d0fb2c16662/crates/system/drivers/src/drivers/drivers.rs#L3) | 资源按实例拥有。搜索数据源独立于 reducer，根库无需知道网络与凭据 |
| [Tuist native-edges](https://github.com/tuist/native-edges/blob/e37ce76ec28ba09ab5a64542cdd77304829f7b69/core/src/bridge.rs#L1) | 以窄的 UniFFI API 生成 Swift 与 Kotlin，演示采用实例化会话 |
| [Bitwarden Wasm](https://github.com/bitwarden/sdk-internal/blob/3bc960095e35f0adfcfe4d24079a9cebe1b10481/crates/bitwarden-wasm-internal/Cargo.toml#L1) · [UniFFI](https://github.com/bitwarden/sdk-internal/blob/3bc960095e35f0adfcfe4d24079a9cebe1b10481/crates/bitwarden-uniffi/Cargo.toml#L1) | 复用业务类型。当前五端的宿主差异由同一 fork 的各后端处理 |
| [Turmoil](https://github.com/tokio-rs/turmoil/blob/5388c6a008a2950c87f1e4f0339f5038236b9a1e/crates/turmoil/src/sim.rs#L1) | 把虚拟时间与网络故障模拟分层。当前只做受控时钟、异步会话验证，没有模拟 TCP 故障 |

## 调研结论如何落到实现


| 讨论项 | 采用方式 |
| --- | --- |
| 通用异步执行器 | [fork 的 Actor](https://github.com/EverglowStudio/uniffi-rs/blob/9339bfdc850109c685f5c5e17119800fa07288fb/uniffi_core/src/async_runtime/actor/mod.rs) 串行处理输入，[托管任务](https://github.com/EverglowStudio/uniffi-rs/blob/9339bfdc850109c685f5c5e17119800fa07288fb/uniffi_core/src/async_runtime/actor/managed.rs)执行可取消工作 |
| 回放容量 | [录制器](../src/replay.rs)把移出帧的步后状态、时间和任务表作为检查点。[容量为 1 的测试](../demo/tests/replay.rs)从在途任务恢复 |
| 打点管线 | [纯指标映射](../demo/src/search.rs)与[授权缓冲](../src/metrics.rs)分开，回放校验映射但不采集 |
| 多端绑定 | [fork 的运行时](https://github.com/EverglowStudio/uniffi-rs/blob/9339bfdc850109c685f5c5e17119800fa07288fb/uniffi_core/src/async_runtime/mod.rs)提供 `BoxStream`。[CLI](https://github.com/EverglowStudio/uniffi-rs/blob/9339bfdc850109c685f5c5e17119800fa07288fb/uniffi/src/cli/javascript.rs)生成 Wasm 和 N-API，[ArkTS 生成器](https://github.com/EverglowStudio/uniffi-rs/blob/9339bfdc850109c685f5c5e17119800fa07288fb/uniffi_js_facade/src/ark.rs)额外应用[本地补丁](../tools/patches/ark-stream-owner.patch) |

## 对照样本来源

[host.json](../demo/tests/fixtures/host.json) 记录了 19 步合成的搜索事件。原始输入只含临时编号、候选总数和每页保留数量。它没有真实聊天内容。测试用连续合成 ID 构造逐行回包，逐步核对命令、偏移、数量和 UI 标志。它不能证明真实消息身份归一化、后端顺序或页面绘制完全一致。
