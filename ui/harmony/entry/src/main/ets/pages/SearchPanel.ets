import { Intent, Row as SearchRow, SearchView, Session, Snapshot, UniFfiStream, search_demo } from 'search-demo'
import { releaseReference } from 'search-demo/platform'

@Entry
@Component
struct SearchPanel {
  private owner: Session | null = null
  private stream: UniFfiStream<Snapshot> | null = null
  private generation: number = 0
  @State private draft: string = 'rust'
  @State private state: SearchView | null = null
  @State private failure: string = ''

  aboutToAppear(): void {
    const generation = ++this.generation
    this.observe(generation).catch((): void => {
      if (generation === this.generation) this.failure = '搜索会话不可用'
    })
  }

  aboutToDisappear(): void {
    this.generation++
    this.owner = null
    this.state = null
    const stream = this.stream
    this.stream = null
    if (stream !== null) {
      stream.cancel().catch((): void => { console.error('Search subscription cancellation failed') })
    }
  }

  private async observe(generation: number): Promise<void> {
    const owner = await search_demo.Session.open()
    try {
      if (generation !== this.generation) return
      this.owner = owner
      const stream = owner.updates()
      this.stream = stream
      try {
        while (generation === this.generation) {
          const step = await stream.next()
          if (generation !== this.generation || step.kind === 'done') break
          if (step.kind === 'error') throw step.error
          this.state = step.value.view
        }
      } finally {
        if (this.stream === stream) this.stream = null
        await stream.cancel()
      }
    } finally {
      if (this.owner === owner) this.owner = null
      try { await owner.shutdown() } finally { releaseReference(owner) }
    }
  }

  private send(intent: Intent): void {
    const owner = this.owner
    if (owner === null) return
    this.failure = ''
    owner.dispatch(intent).catch((): void => {
      if (this.owner === owner) this.failure = '无法提交搜索请求'
    })
  }

  build() {
    Column({ space: 12 }) {
      TextInput({ text: this.draft }).onChange((value: string) => { this.draft = value })
      Row({ space: 12 }) {
        Button('搜索').onClick(() => { this.send(search_demo.Intent.Start({ query: this.draft })) })
        Button('清空').onClick(() => { this.send(search_demo.Intent.Reset) })
      }
      if (this.failure) { Text(this.failure) }
      if (this.state?.pending) { LoadingProgress().width(24).height(24) }
      Text('共 ' + (this.state?.rows.length ?? 0).toString() + ' 条')
      if (this.state?.failed) {
        Button('重试').onClick(() => { this.send(search_demo.Intent.Retry) })
      } else if (this.state?.more) {
        Button('加载更多').enabled(!this.state?.pending).onClick(() => { this.send(search_demo.Intent.More) })
      }
      List() {
        ForEach(this.state?.rows ?? [], (row: SearchRow) => {
          ListItem() { Text(row.title).padding(12) }
        }, (row: SearchRow) => row.id.toString())
      }.layoutWeight(1)
    }.padding(16).height('100%')
  }
}
