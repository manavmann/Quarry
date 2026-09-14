<script setup lang="ts">
import { computed } from "vue";
import { useRoute } from "vue-router";

const route = useRoute();
const inRuns = computed(() =>
  ["runs", "run", "job"].includes(String(route.name)),
);
</script>

<template>
  <div class="app quarry-dark">
    <a class="skip-link" href="#content">Skip to content</a>
    <aside class="sidebar">
      <RouterLink class="brand" to="/">
        <span class="brand-icon"
          ><i class="pi pi-box" aria-hidden="true"></i
        ></span>
        Quarry
      </RouterLink>
      <nav aria-label="Operations">
        <RouterLink to="/" :class="{ selected: route.name === 'overview' }">
          <i class="pi pi-th-large" aria-hidden="true"></i> Overview
        </RouterLink>
        <RouterLink to="/runs" :class="{ selected: inRuns }">
          <i class="pi pi-sitemap" aria-hidden="true"></i> Pipeline runs
        </RouterLink>
        <RouterLink
          to="/workers"
          :class="{ selected: route.name === 'workers' }"
        >
          <i class="pi pi-server" aria-hidden="true"></i> Workers
        </RouterLink>
      </nav>
    </aside>
    <main id="content" class="workspace" tabindex="-1">
      <RouterView />
    </main>
  </div>
</template>
