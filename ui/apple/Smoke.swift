@main struct Smoke {
    static func main() async throws {
        let session = try await Session.open()
        let feed = session.updates()
        session.enableMetrics(enabled: true)
        var pages: [Int] = []
        for try await snapshot in feed {
            if snapshot.revision == 0 {
                try await session.dispatch(intent: .start(query: "rust"))
                continue
            }
            let view = snapshot.view
            if view.pending { continue }
            pages.append(view.rows.count)
            if view.more {
                try await session.dispatch(intent: .more)
            } else {
                try await session.shutdown()
            }
        }
        try await feed.close()
        precondition(pages == [19, 39, 44])
        precondition(session.snapshot() == nil)
        precondition(session.drainMetrics().events.map(\.kind) == [
            .searchStarted, .pageNonempty, .moreStarted, .pageNonempty, .moreStarted, .pageNonempty
        ])
        print("Swift pages", pages)
    }
}
