import { UIAbility } from '@kit.AbilityKit'
import { window } from '@kit.ArkUI'

export default class EntryAbility extends UIAbility {
  onWindowStageCreate(stage: window.WindowStage): void {
    try {
      stage.loadContent('pages/SearchPanel').catch((): void => { console.error('Cannot load SearchPanel') })
    } catch {
      console.error('Cannot start SearchPanel')
    }
  }
}
