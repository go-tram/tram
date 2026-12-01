import { createRouter, createWebHistory } from 'vue-router'

export const router = createRouter({
  history: createWebHistory(),
  routes: [
    { path: '/', name: 'overview', component: () => import('./views/Overview.vue') },
    { path: '/engines', name: 'engines', component: () => import('./views/Engines.vue') },
    { path: '/engines/:ns/:name', name: 'engine', component: () => import('./views/EngineDetail.vue'), props: true },
    { path: '/streams', name: 'streams', component: () => import('./views/Streams.vue') },
    { path: '/streams/new', name: 'new-stream', component: () => import('./views/NewStream.vue') },
    { path: '/streams/:ns/:name', name: 'stream', component: () => import('./views/StreamDetail.vue'), props: true },
    { path: '/new/:kind(engines|streams)', name: 'new', component: () => import('./views/NewResource.vue'), props: true },
    // The Stream Builder became the pages of a Stream; old links still work.
    { path: '/build', redirect: '/streams/new' },
    { path: '/build/:ns/:name', redirect: (to) => `/streams/${to.params.ns}/${to.params.name}` },
    { path: '/components', name: 'components', component: () => import('./views/Components.vue') },
    { path: '/:rest(.*)', name: 'missing', component: () => import('./views/NotFound.vue') },
  ],
})
