package demo

import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.flow.collect
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import uniffi.search_demo.Intent
import uniffi.search_demo.MetricKind.*
import uniffi.search_demo.Session
import uniffi.search_demo.Snapshot

private suspend fun sharedSearch(session: Session): Int = coroutineScope {
    val listInitial = CompletableDeferred<Snapshot>()
    val list = launch {
        session.updates().collect { listInitial.complete(it) }
        error("List subscription ended before the page left")
    }

    val detail = session.updates().first { frame ->
        if (frame.revision == 0uL) {
            check(frame == listInitial.await())
            list.cancelAndJoin()
            session.dispatch(Intent.Start("rust"))
            return@first false
        }
        !frame.view.pending
    }
    check(detail.view.query == "rust" && !detail.view.failed)
    detail.view.rows.size
}

private suspend fun checkSharedSession() {
    Session.open().use { session ->
        session.enableMetrics(true)
        check(sharedSearch(session) == 19)
        check(session.drainMetrics().events.map { it.kind } == listOf(SEARCH_STARTED, PAGE_NONEMPTY))
        check(session.drainMetrics().events.isEmpty())
    }
}

fun main() = runBlocking {
    withTimeout(5000) {
        val owner = Session.open()
        owner.use { session ->
            session.enableMetrics(true)
            val pages = mutableListOf<Int>()
            check(session.updates().first().revision == 0uL)
            session.dispatch(Intent.Start("rust"))
            session.updates().first { frame ->
                val view = frame.view
                if (view.pending) return@first false
                pages.add(view.rows.size)
                if (view.more) session.dispatch(Intent.More)
                !view.more
            }
            check(pages == listOf(19, 39, 44))
            check(session.drainMetrics().events.map { it.kind } == listOf(
                SEARCH_STARTED, PAGE_NONEMPTY, MORE_STARTED, PAGE_NONEMPTY, MORE_STARTED, PAGE_NONEMPTY
            ))
            println("Kotlin pages $pages")
        }
        owner.shutdown()
        check(runCatching { owner.updates() }.exceptionOrNull() is IllegalStateException)
        checkSharedSession()
    }
}
