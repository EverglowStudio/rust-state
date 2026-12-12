package demo

import kotlinx.coroutines.flow.collect
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import uniffi.search_demo.Intent
import uniffi.search_demo.MetricKind.*
import uniffi.search_demo.Session

fun main() = runBlocking {
    withTimeout(5000) {
        val session = Session.open()
        try {
            session.enableMetrics(true)
            val pages = mutableListOf<Int>()
            session.updates().collect { frame ->
                val view = frame.view
                if (frame.revision == 0uL) {
                    session.dispatch(Intent.Start("rust"))
                } else if (!view.pending) {
                    pages.add(view.rows.size)
                    if (view.more) session.dispatch(Intent.More) else session.shutdown()
                }
            }
            check(pages == listOf(19, 39, 44))
            check(session.snapshot() == null)
            check(session.drainMetrics().events.map { it.kind } == listOf(
                SEARCH_STARTED, PAGE_NONEMPTY, MORE_STARTED, PAGE_NONEMPTY, MORE_STARTED, PAGE_NONEMPTY
            ))
            println("Kotlin pages $pages")
        } finally {
            try { session.shutdown() } finally { session.close() }
        }
    }
}
