@main struct Smoke {
    static func main() async {
        let session = Session()
        let feed = session.subscribe()
        let first = await feed.next()
        precondition(first?.revision == 0)
        session.enableMetrics(enabled: true)
        precondition(session.start(query: "rust"))
        var pages: [Int] = []
        while let frame = await feed.next(), !frame.closed {
            if frame.pending { continue }
            pages.append(frame.rows.count)
            if frame.more {
                precondition(session.more())
            } else {
                await session.shutdown()
            }
        }
        precondition(pages == [19, 39, 44])
        precondition(session.drainMetrics().events == [.pageNonempty, .pageNonempty, .pageNonempty])
        precondition(!session.more())
        print("Swift pages", pages)
    }
}
