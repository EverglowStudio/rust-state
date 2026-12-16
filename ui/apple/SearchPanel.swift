import SwiftUI

struct SearchPanel: SwiftUI.View {
    @State private var draft = "rust"
    @State private var session: Session?
    @State private var view: SearchView?
    @State private var errorText = ""

    private func send(_ intent: Intent) {
        guard let owner = session else { return }
        errorText = ""
        Task {
            do { try await owner.dispatch(intent: intent) }
            catch is CancellationError { return }
            catch { if session === owner { errorText = "无法提交搜索请求" } }
        }
    }

    private func observe(_ owner: Session) async {
        guard !Task.isCancelled else { return }
        session = owner
        view = nil
        errorText = ""
        defer { if session === owner { session = nil; view = nil } }
        do {
            for try await snapshot in try owner.updates() {
                guard !Task.isCancelled, session === owner else { break }
                view = snapshot.view
            }
        } catch is CancellationError {
            return
        } catch {
            if !Task.isCancelled && session === owner { errorText = "搜索流中断" }
        }
    }

    var body: some SwiftUI.View {
        VStack(alignment: .leading) {
            HStack {
                TextField("关键词", text: $draft)
                Button("搜索") { send(.start(query: draft)) }
                Button("清空") { send(.reset) }
            }
            .disabled(session == nil)
            if !errorText.isEmpty { Text(errorText) }
            if let view {
                if view.pending { ProgressView() }
                Text("共 \(view.rows.count) 条")
                List(view.rows, id: \.id) { row in Text(row.title) }
                if view.failed {
                    Button("重试") { send(.retry) }
                } else if view.more {
                    Button("加载更多") { send(.more) }.disabled(view.pending)
                }
            }
        }
        .task {
            let owner: Session
            do { owner = try await Session.open() }
            catch is CancellationError { return }
            catch {
                if !Task.isCancelled { errorText = "搜索会话不可用" }
                return
            }
            // The generated owner waits for its subscriptions even on cancellation.
            do { try await owner.use(observe) }
            catch { print("关闭搜索会话失败", error) }
        }
    }
}
