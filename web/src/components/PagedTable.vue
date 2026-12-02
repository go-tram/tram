<script setup lang="ts">
import { computed, nextTick, onMounted, ref, useAttrs, watch } from 'vue'
import { NDataTable } from 'naive-ui'
import { useResizeObserver, useWindowSize } from '@vueuse/core'

// PagedTable is the table of every page: instead of growing below the
// window, it pages. As many rows as fit between its top and the bottom of
// the window make a page, unless pageSize fixes them, for a table that
// shares the page with others. Every other attribute goes to NDataTable.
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
// rowHeight is the tallest row seen since the window last changed size, so
// that a page of tall rows fits as well as one of short rows.
let rowHeight = 0

// The padding of the content and of the card around the table, and the
// pagination under it.
const below = 24 + 12 + 40

function fit() {
  const el = root.value
  if (!el || props.pageSize) return
  const rect = el.getBoundingClientRect()
  if (!rect.width) return // hidden, as in a tab that is not shown
  const small = attrs.size === 'small'
  for (const tr of el.querySelectorAll<HTMLElement>('.n-data-table-tbody .n-data-table-tr:not(.n-data-table-tr--expanded)')) {
    rowHeight = Math.max(rowHeight, tr.offsetHeight)
  }
  const row = rowHeight || (small ? 39 : 47)
  const head = el.querySelector<HTMLElement>('.n-data-table-thead')?.offsetHeight ?? (small ? 39 : 47)
  const room = window.innerHeight - rect.top - head - below - props.reserve
  const size = Math.max(3, Math.floor(room / row))
  if (size !== fitted.value) fitted.value = size
}

const size = computed(() => props.pageSize ?? fitted.value)
const pages = computed(() => Math.max(1, Math.ceil(props.data.length / size.value)))
// A list that shrinks, by a filter or a refetch, keeps a page that exists.
watch(pages, (n) => { if (page.value > n) page.value = n })

const pagination = computed(() => props.data.length > size.value && {
  page: page.value,
  pageSize: size.value,
  onUpdatePage: (p: number) => (page.value = p),
  prefix: ({ itemCount }: { itemCount?: number }) => `${itemCount} total`,
})

const { width, height } = useWindowSize()
watch([width, height], () => { rowHeight = 0; fit() })
// A table in a tab gets its size once the tab shows.
useResizeObserver(root, () => fit())
watch(() => [props.data, page.value], () => nextTick(fit))
onMounted(fit)
</script>

<template>
  <div ref="root">
    <NDataTable v-bind="$attrs" :data="data" :pagination="pagination" />
  </div>
</template>
