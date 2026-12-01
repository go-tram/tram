// What the nodes and edges of a StreamFlow need from it: whether it edits,
// the rates to show, and the menus and actions of the builder.
import type { InjectionKey, Ref } from 'vue'
import type { NodeRates } from '../types'
import type { Mark } from '../streamEditor'

export interface FlowContext {
  editable: Ref<boolean>
  selected: Ref<string | undefined>
  rates: Ref<Record<string, NodeRates> | undefined>
  // marks are the components that are new or changed and not applied yet.
  marks: Ref<Record<string, Mark> | undefined>
  openAdd: (ev: MouseEvent, parent: string) => void
  openInsert: (ev: MouseEvent, parent: string, child: string) => void
  remove: (name: string) => void
}

export const flowContext: InjectionKey<FlowContext> = Symbol('flowContext')
