import { createRouter, createWebHistory } from 'vue-router'

export const router = createRouter({
  history: createWebHistory(),
  routes: [
    { path: '/', name: 'overview', component: () => import('./views/Overview.vue') },
    { path: '/engines', name: 'engines', component: () => import('./views/Engines.vue') },
    { path: '/engines/:ns/:name', name: 'engine', component: () => import('./views/EngineDetail.vue'), props: true },
    { path: '/streams', name: 'streams', component: () => import('./views/Streams.vue') },
    { path: '/streams/:ns/:name', name: 'stream', component: () => import('./views/StreamDetail.vue'), props: true },
    { path: '/new/:kind(engines|streams)', name: 'new', component: () => import('./views/NewResource.vue'), props: true },
    { path: '/build', name: 'build', component: () => import('./views/StreamBuilder.vue') },
    { path: '/build/:ns/:name', name: 'build-stream', component: () => import('./views/StreamBuilder.vue'), props: true },
    { path: '/components', name: 'components', component: () => import('./views/Components.vue') },
    { path: '/:rest(.*)', name: 'missing', component: () => import('./views/NotFound.vue') },
  ],
})
