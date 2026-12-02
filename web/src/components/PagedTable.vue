<script setup lang="ts">
import { computed, nextTick, onMounted, ref, useAttrs, watch } from 'vue'
import { NDataTable } from 'naive-ui'
import { useResizeObserver, useWindowSize } from '@vueuse/core'

// PagedTable is the table of every page: instead of growing below the
// window, it has a fixed height and pages. It reaches from its top to the
// bottom of the window, however many rows it holds, and a page is as many
// rows as fit; pageSize fixes the rows instead, for a table that shares the
// page with others. What grows within it, such as an opened row, scrolls
// inside its body; the header and the pagination stay. Every other attribute
// goes to NDataTable.
defineOptions({ inheritAttrs: false })
const props = withDefaults(defineProps<{
  data: any[]
  pageSize?: number
  // reserve is the room in px below the table that stays free for what
  // follows it on the page.
  reserve?: number
}>(), { reserve: 0 })
const attrs = useAttrs()

const root = ref<HTMLElement | null>(null)
const page = ref(1)
const fitted = ref(10)
const height = ref(0)
// rowHeight is the tallest closed row seen since the window last changed
// size, so that a page of tall rows fits as well as one of short rows.
let rowHeight = 0

// Below the table: the padding of the card around it and of the content.
const below = 12 + 1 + 20
// Rows a page has at least, however small the window.
const minRows = 3

function fit() {
  const el = root.value
  if (!el) return
  const rect = el.getBoundingClientRect()
  if (!rect.width) return // hidden, as in a tab that is not shown
  const small = attrs.size === 'small'
  // A table of fixed rows takes the height of a row of one line; taller rows
  // scroll inside it. Long values in its columns should be cut instead.
  if (props.pageSize) rowHeight = 0
  else for (const tr of el.querySelectorAll<HTMLElement>('.n-data-table-tbody .n-data-table-tr:not(.n-data-table-tr--expanded)')) {
    rowHeight = Math.max(rowHeight, tr.offsetHeight)
  }
  const row = rowHeight || (small ? 39 : 47)
  const head = el.querySelector<HTMLElement>('.n-data-table-thead')?.offsetHeight ?? (small ? 39 : 47)
  const pager = (el.querySelector<HTMLElement>('.n-data-table__pagination')?.offsetHeight ?? 28) + 12
  // The borders of the table.
  const frame = head + pager + 2
  if (props.pageSize) {
    height.value = frame + props.pageSize * row
    return
  }
  const room = Math.floor(window.innerHeight - rect.top - below - props.reserve)
  const rows = Math.max(minRows, Math.floor((room - frame) / row))
  height.value = Math.max(room, frame + rows * row)
  if (rows !== fitted.value) fitted.value = rows
}

const size = computed(() => props.pageSize ?? fitted.value)
const pages = computed(() => Math.max(1, Math.ceil(props.data.length / size.value)))
// A list that shrinks, by a filter or a refetch, keeps a page that exists.
watch(pages, (n) => { if (page.value > n) page.value = n })

// The pagination shows even with a single page, so the table looks the same
// however many rows it holds.
const pagination = computed(() => ({
  page: page.value,
  pageSize: size.value,
  onUpdatePage: (p: number) => (page.value = p),
  prefix: ({ itemCount }: { itemCount?: number }) => `${itemCount} total`,
}))

const { width: windowWidth, height: windowHeight } = useWindowSize()
watch([windowWidth, windowHeight], () => { rowHeight = 0; fit() })
// A table in a tab gets its size once the tab shows.
useResizeObserver(root, () => fit())
watch(() => [props.data, page.value], () => nextTick(fit))
onMounted(fit)
</script>

<template>
  <div ref="root" :style="height ? { height: `${height}px` } : undefined">
    <NDataTable v-bind="$attrs" :data="data" :pagination="pagination" flex-height style="height: 100%" />
  </div>
</template>
