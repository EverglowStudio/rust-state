package demo

import androidx.compose.foundation.layout.Column
import androidx.compose.foundation.lazy.LazyColumn
import androidx.compose.foundation.lazy.items
import androidx.compose.material3.*
import androidx.compose.runtime.*
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.withContext
import uniffi.search_demo.Session
import uniffi.search_demo.Snapshot

@Composable
fun SearchPanel() {
    var query by remember { mutableStateOf("rust") }
    var owner by remember { mutableStateOf<Session?>(null) }
    var snapshot by remember { mutableStateOf<Snapshot?>(null) }
    var rejected by remember { mutableStateOf(false) }

    LaunchedEffect(Unit) {
        val session = Session()
        val stream = session.subscribe()
        owner = session
        try {
            while (true) {
                val view = stream.next() ?: break
                if (view.closed) break
                snapshot = view
            }
        } finally {
            owner = null
            withContext(NonCancellable) {
                try { session.shutdown() } finally { stream.close(); session.close() }
            }
        }
    }
    Column {
        OutlinedTextField(query, { query = it }, label = { Text("关键词") })
        Button(enabled = owner != null, onClick = { rejected = owner?.start(query) != true }) { Text("搜索") }
        TextButton(enabled = owner != null, onClick = { rejected = owner?.reset() != true }) { Text("清空") }
        if (rejected) Text("请求未入队，请缩短关键词或稍后重试。")
        snapshot?.let { view ->
            if (view.pending) LinearProgressIndicator()
            if (view.failed) Text("搜索失败，请重试。")
            Text("共 ${view.rows.size} 条")
            if (view.more) {
                Button(enabled = !view.pending, onClick = { rejected = owner?.more() != true }) {
                    Text(if (view.failed) "重试本页" else "加载更多")
                }
            }
            LazyColumn { items(view.rows, key = { it.id.toLong() }) { Text(it.title) } }
        }
    }
}
