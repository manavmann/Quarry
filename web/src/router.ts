import { createRouter, createWebHistory } from "vue-router";
import Overview from "./views/Overview.vue";
import Runs from "./views/Runs.vue";
import RunDetail from "./views/RunDetail.vue";
import JobDetail from "./views/JobDetail.vue";
import Workers from "./views/Workers.vue";
import NotFound from "./views/NotFound.vue";

export const router = createRouter({
  history: createWebHistory(),
  routes: [
    { path: "/", name: "overview", component: Overview },
    { path: "/runs", name: "runs", component: Runs },
    { path: "/runs/:id", name: "run", component: RunDetail, props: true },
    { path: "/jobs/:id", name: "job", component: JobDetail, props: true },
    { path: "/workers", name: "workers", component: Workers },
    { path: "/:pathMatch(.*)*", component: NotFound },
  ],
  scrollBehavior: (to, from, saved) =>
    saved ?? (to.path !== from.path ? { top: 0 } : undefined),
});
