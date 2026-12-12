import { SearchSession } from 'libsearch_ohos.so'

interface RowValue {
  id: number
  title: string
}

interface Snapshot {
  revision: number
  rows: RowValue[]
  pending: boolean
  more: boolean
  failed: boolean
  closed: boolean
}

@Entry
@Component
struct SearchPanel {
  private owner: SearchSession | null = null
  @State private query: string = 'rust'
  @State private snapshot: Snapshot | null = null
  @State private error: string = ''

  aboutToAppear(): void {
    const owner = new SearchSession()
    this.owner = owner
    this.observe(owner).catch(() => {
      if (this.owner === owner) this.error = '搜索流中断'
    })
  }

  aboutToDisappear(): void {
    const owner = this.owner
    this.owner = null
    this.snapshot = null
    owner?.shutdown().catch(() => { console.error('Search shutdown failed') })
  }

  private async observe(owner: SearchSession): Promise<void> {
    while (this.owner === owner) {
      const json = await owner.nextJson()
      if (this.owner !== owner || !json) return
      const value = JSON.parse(json) as Snapshot
      if (value.closed) return
      this.snapshot = value
    }
  }

  private admitted(ok: boolean): void {
    this.error = ok ? '' : '请求未入队，请缩短关键词或稍后重试。'
  }

  build() {
    Column({ space: 12 }) {
      TextInput({ text: this.query }).onChange((value: string) => { this.query = value })
      Row({ space: 12 }) {
        Button('搜索').onClick(() => { this.admitted(this.owner?.start(this.query) ?? false) })
        Button('清空').onClick(() => { this.admitted(this.owner?.reset() ?? false) })
      }
      if (this.error) { Text(this.error) }
      if (this.snapshot?.pending) { LoadingProgress().width(24).height(24) }
      if (this.snapshot?.failed) { Text('搜索失败，请重试。') }
      Text('共 ' + (this.snapshot?.rows.length ?? 0).toString() + ' 条')
      if (this.snapshot?.more) {
        Button(this.snapshot?.failed ? '重试本页' : '加载更多')
          .enabled(!this.snapshot?.pending)
          .onClick(() => { this.admitted(this.owner?.more() ?? false) })
      }
      List() {
        ForEach(this.snapshot?.rows ?? [], (item: RowValue) => {
          ListItem() { Text(item.title) }
        }, (item: RowValue) => item.id.toString())
      }.layoutWeight(1)
    }.padding(16).height('100%')
  }
}
