import SwiftUI

// Compile beside the generated search_demo.swift in the app target.
struct SearchPanel: SwiftUI.View {
    @State private var query = "rust"
    @State private var session: Session?
    @State private var snapshot: Snapshot?
    @State private var rejected = false

    var body: some SwiftUI.View {
        VStack(alignment: .leading) {
            HStack {
                TextField("关键词", text: $query)
                Button("搜索") { rejected = session?.start(query: query) != true }
                Button("清空") { rejected = session?.reset() != true }
            }
            .disabled(session == nil)
            if rejected { Text("请求未入队，请缩短关键词或稍后重试。") }
            if let state = snapshot {
                if state.pending { ProgressView() }
                if state.failed { Text("搜索失败，请重试。") }
                Text("共 \(state.rows.count) 条")
                List(state.rows, id: \.id) { row in Text(row.title) }
                if state.more {
                    Button(state.failed ? "重试本页" : "加载更多") {
                        rejected = session?.more() != true
                    }.disabled(state.pending)
                }
            }
        }
        .padding()
        .task {
            let owner = Session()
            let updates = owner.subscribe()
            session = owner
            await withTaskCancellationHandler {
                while let view = await updates.next() {
                    guard !Task.isCancelled, session === owner, !view.closed else { break }
                    snapshot = view
                }
                await owner.shutdown()
                if session === owner { session = nil; snapshot = nil }
            } onCancel: {
                // Wake a reader suspended in next() even when no new actions arrive.
                Task { await owner.shutdown() }
            }
        }
    }
}
