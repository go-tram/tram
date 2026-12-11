import { createRouter, createWebHistory } from 'vue-router'

export const router = createRouter({
  history: createWebHistory(),
  routes: [
    { path: '/', name: 'overview', component: () => import('./views/Overview.vue') },
    { path: '/depots', name: 'depots', component: () => import('./views/Depots.vue') },
    { path: '/depots/:ns/:name', name: 'depot', component: () => import('./views/DepotDetail.vue'), props: true },
    { path: '/lines', name: 'lines', component: () => import('./views/Lines.vue') },
    { path: '/lines/new', name: 'new-line', component: () => import('./views/NewLine.vue') },
    { path: '/lines/:ns/:name', name: 'line', component: () => import('./views/LineDetail.vue'), props: true },
    { path: '/new/:kind(depots|lines)', name: 'new', component: () => import('./views/NewResource.vue'), props: true },
    // The Line Builder became the pages of a Line; old links still work.
    { path: '/build', redirect: '/lines/new' },
    { path: '/build/:ns/:name', redirect: (to) => `/lines/${to.params.ns}/${to.params.name}` },
    { path: '/components', name: 'components', component: () => import('./views/Components.vue') },
    { path: '/:rest(.*)', name: 'missing', component: () => import('./views/NotFound.vue') },
  ],
})
