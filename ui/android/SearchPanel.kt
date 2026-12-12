package demo

import androidx.compose.foundation.layout.Column
import androidx.compose.foundation.lazy.LazyColumn
import androidx.compose.foundation.lazy.items
import androidx.compose.material3.*
import androidx.compose.runtime.*
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.flow.collect
import kotlinx.coroutines.launch
import kotlinx.coroutines.withContext
import uniffi.search_demo.Intent
import uniffi.search_demo.SearchView
import uniffi.search_demo.Session

@Composable
fun SearchPanel() {
    var draft by remember { mutableStateOf("rust") }
    var owner by remember { mutableStateOf<Session?>(null) }
    var state by remember { mutableStateOf<SearchView?>(null) }
    var error by remember { mutableStateOf("") }
    val scope = rememberCoroutineScope()

    fun send(intent: Intent) {
        val session = owner ?: return
        error = ""
        scope.launch {
            try { session.dispatch(intent) }
            catch (e: CancellationException) { throw e }
            catch (_: Exception) { error = "无法提交搜索请求" }
        }
    }

    LaunchedEffect(Unit) {
        try {
            val session = Session.open()
            owner = session
            try {
                session.updates().collect { state = it.view }
            } finally {
                owner = null
                state = null
                withContext(NonCancellable) {
                    try { session.shutdown() } finally { session.close() }
                }
            }
        } catch (e: CancellationException) { throw e }
        catch (_: Exception) { error = "搜索会话不可用" }
    }

    Column {
        OutlinedTextField(draft, { draft = it }, label = { Text("关键词") })
        Button(enabled = owner != null, onClick = { send(Intent.Start(draft)) }) { Text("搜索") }
        TextButton(enabled = owner != null, onClick = { send(Intent.Reset) }) { Text("清空") }
        if (error.isNotEmpty()) Text(error)
        state?.let { view ->
            if (view.pending) LinearProgressIndicator()
            Text("共 ${view.rows.size} 条")
            if (view.failed) {
                Button(onClick = { send(Intent.Retry) }) { Text("重试") }
            } else if (view.more) {
                Button(enabled = !view.pending, onClick = { send(Intent.More) }) { Text("加载更多") }
            }
            LazyColumn { items(view.rows, key = { it.id.toLong() }) { Text(it.title) } }
        }
    }
}
