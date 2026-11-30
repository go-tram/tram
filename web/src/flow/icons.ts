// An icon per component type, so a graph reads at a glance.
import type { Component } from 'vue'
import {
  ArchiveOutline, ArrowForwardOutline, BugOutline, CloudDownloadOutline, CloudUploadOutline, ColorWandOutline,
  CubeOutline, FunnelOutline, LayersOutline, ListOutline, LockClosedOutline, LockOpenOutline, ShieldCheckmarkOutline,
  SparklesOutline, SwapHorizontalOutline, TimerOutline, TrashOutline,
} from '@vicons/ionicons5'
import type { FlowKind } from './layout'

const byType: Record<string, Component> = {
  'source:otlp': CloudDownloadOutline,
  'source:broker': SwapHorizontalOutline,
  'source:buffer': ArchiveOutline,
  'source:generator': SparklesOutline,
  'stage:filter': FunnelOutline,
  'stage:validation': ShieldCheckmarkOutline,
  'stage:transform': ColorWandOutline,
  'stage:value_map': ListOutline,
  'stage:encryption': LockClosedOutline,
  'stage:decryption': LockOpenOutline,
  'stage:batch': LayersOutline,
  'stage:delay': TimerOutline,
  'stage:noop': ArrowForwardOutline,
  'sink:otlp': CloudUploadOutline,
  'sink:broker': SwapHorizontalOutline,
  'sink:buffer': ArchiveOutline,
  'sink:debug': BugOutline,
  'sink:noop': TrashOutline,
}

export function iconOf(kind: FlowKind, type: string): Component {
  return byType[`${kind}:${type}`] ?? CubeOutline
}
