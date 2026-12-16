@main struct Smoke {
    static func search(_ session: Session) async throws -> ([Int], Snapshot?, Report) {
        session.enableMetrics(enabled: true)
        try await session.dispatch(intent: .start(query: "rust"))
        var pages: [Int] = []
        for try await snapshot in try session.updates() {
            let view = snapshot.view
            if view.pending { continue }
            pages.append(view.rows.count)
            guard view.more else { break }
            try await session.dispatch(intent: .more)
        }
        return (pages, session.snapshot(), session.drainMetrics())
    }

    static func checkClosed(_ session: Session) async throws {
        precondition((try? session.updates()) == nil, "Closed session accepted a subscription")
        try await session.shutdown()
    }

    static func sharedSearch(_ session: Session) async throws -> Int {
        let list = try session.updates()
        var listFrames = list.makeAsyncIterator()
        var detail = try session.updates().makeAsyncIterator()
        let initial = try await detail.next()
        let listInitial = try await listFrames.next()
        precondition(initial?.revision == 0 && listInitial == initial)

        // Leaving the list cancels and joins only its subscription.
        try await list.close()
        try await session.dispatch(intent: .start(query: "rust"))
        while let frame = try await detail.next() {
            if frame.view.pending { continue }
            precondition(frame.view.query == "rust" && !frame.view.failed)
            return frame.view.rows.count
        }
        preconditionFailure("Detail subscription ended before the search completed")
    }

    static func checkSharedSession() async throws {
        let owner = try await Session.open()
        try await owner.use { session in
            session.enableMetrics(enabled: true)
            let rows = try await sharedSearch(session)
            precondition(rows == 19)
            precondition(session.drainMetrics().events.map(\.kind) == [.searchStarted, .pageNonempty])
            precondition(session.drainMetrics().events.isEmpty)
        }
    }

    static func checkCancellation() async throws {
        let owner = try await Session.open()
        let (started, signal) = AsyncStream<Void>.makeStream()
        let reader = Task {
            defer { signal.finish() }
            try await owner.use { session in
                for try await _ in try session.updates() { signal.yield(()) }
            }
        }
        for await _ in started { break }
        reader.cancel()
        do {
            try await reader.value
            preconditionFailure("Cancelled reader returned normally")
        } catch is CancellationError {
            try await checkClosed(owner)
        }
    }

    static func main() async throws {
        let session = try await Session.open()
        let (pages, last, report): ([Int], Snapshot?, Report)
        do { (pages, last, report) = try await session.use(search) }
        catch {
            // Re-read the shared cleanup result without losing the original error.
            do { try await session.shutdown() }
            catch { print("关闭搜索会话失败", error) }
            throw error
        }
        precondition(pages == [19, 39, 44])
        precondition(last?.view.rows.count == 44)
        precondition(report.events.map(\.kind) == [
            .searchStarted, .pageNonempty, .moreStarted, .pageNonempty, .moreStarted, .pageNonempty
        ])
        try await checkClosed(session)
        try await checkCancellation()
        try await checkSharedSession()
        print("Swift pages", pages)
    }
}
