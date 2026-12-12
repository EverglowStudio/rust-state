package demo

import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import uniffi.search_demo.Metric
import uniffi.search_demo.Session

fun main() = runBlocking {
    withTimeout(5000) {
        val session = Session()
        val stream = session.subscribe()
        try {
            check(stream.next()?.revision == 0uL)
            session.enableMetrics(true)
            check(session.start("rust"))
            val pages = mutableListOf<Int>()
            while (true) {
                val view = stream.next() ?: break
                if (view.closed) break
                if (view.pending) continue
                pages.add(view.rows.size)
                if (view.more) check(session.more()) else session.shutdown()
            }
            check(pages == listOf(19, 39, 44))
            check(session.drainMetrics().events == List(3) { Metric.PAGE_NONEMPTY })
            check(!session.more())
            println("Kotlin pages $pages")
        } finally {
            session.shutdown()
            stream.close()
            session.close()
        }
    }
}
