<script setup lang="ts">
import { computed, ref } from "vue";
import { api, runStates } from "../lib/api";
import { useResource } from "../lib/polling";
import LoadState from "../components/LoadState.vue";
import PageNav from "../components/PageNav.vue";
import RunsTable from "../components/RunsTable.vue";
import { timestamp } from "../lib/format";

defineOptions({ name: "OperationsOverview" });

const resource = useResource(
  () => "overview",
  async (signal) => {
    const [counts, failures] = await Promise.all([
      api.overview(signal),
      api.runs({ state: "failed", limit: 4 }, signal),
    ]);
    return { counts, failures };
  },
);
const data = resource.data;
const selection = ref({ state: "", cursor: null as string | null });
const previousCursors = ref<(string | null)[]>([]);
const history = useResource(
  () => selection.value,
  (signal) => api.runs({ ...selection.value, limit: 8 }, signal),
);
const historyPage = history.data;

function setStatus(event: Event) {
  const state = (event.target as HTMLSelectElement).value;
  previousCursors.value = [];
  selection.value = { state, cursor: null };
}

function next() {
  const cursor = historyPage.value?.next_cursor;
  if (!cursor) return;
  previousCursors.value.push(selection.value.cursor);
  selection.value = { ...selection.value, cursor };
}

function prev() {
  selection.value = {
    ...selection.value,
    cursor: previousCursors.value.pop() ?? null,
  };
}

const metrics = computed(() => {
  const value = data.value?.counts;
  return [
    {
      label: "Running pipelines",
      value: value?.runs.running,
      icon: "pi-bolt",
      tone: "accent",
    },
    {
      label: "Succeeded pipelines",
      value: value?.runs.succeeded,
      icon: "pi-check-circle",
      tone: "green",
    },
    {
      label: "Failed pipelines",
      value: value?.runs.failed,
      icon: "pi-times-circle",
      tone: "red",
    },
    {
      label: "Active jobs",
      value: value?.jobs.running,
      icon: "pi-box",
      tone: "accent",
    },
    {
      label: "Available workers",
      value: value?.runners.online,
      icon: "pi-server",
      tone: "green",
    },
    {
      label: "Offline workers",
      value: value?.runners.offline,
      icon: "pi-power-off",
      tone: "muted",
    },
  ];
});
</script>

<template>
  <header class="page-header">
    <div>
      <h1>Operations overview</h1>
      <p>Pipeline activity and worker availability</p>
    </div>
    <span v-if="data" class="live-label"><span></span> Live</span>
  </header>
  <LoadState
    v-if="resource.error.value || !data"
    :error="resource.error.value"
    :loading="!data"
    @refresh="resource.refresh"
  />
  <template v-if="data">
    <section class="metric-grid" aria-label="Operation totals">
      <div v-for="metric in metrics" :key="metric.label" class="metric">
        <span class="metric-label">{{ metric.label }}</span>
        <i :class="['pi', metric.icon, metric.tone]" aria-hidden="true"></i>
        <strong>{{ metric.value ?? 0 }}</strong>
      </div>
    </section>
    <div class="overview-grid">
      <section class="panel" aria-labelledby="recent-activity">
        <header class="panel-header">
          <h2 id="recent-activity">Recent activity</h2>
          <RouterLink to="/runs"
            >All runs <i class="pi pi-arrow-right" aria-hidden="true"></i
          ></RouterLink>
        </header>
        <div class="filters activity-filters">
          <label>
            <span>Status</span>
            <select :value="selection.state" @change="setStatus">
              <option value="">All states</option>
              <option v-for="option in runStates" :key="option">
                {{ option }}
              </option>
            </select>
          </label>
        </div>
        <LoadState
          v-if="history.error.value || !historyPage"
          :error="history.error.value"
          :loading="!historyPage"
          @refresh="history.refresh"
        />
        <RunsTable v-if="historyPage?.items.length" :rows="historyPage.items" />
        <LoadState
          v-else-if="historyPage"
          :empty="
            selection.state
              ? 'No pipeline runs match this status.'
              : 'No pipeline runs yet.'
          "
        />
        <PageNav
          :previous="previousCursors.length > 0"
          :next="historyPage?.has_more ?? false"
          @prev="prev"
          @next="next"
        />
      </section>
      <section class="panel failure-panel">
        <header class="panel-header">
          <h2>Recent failures</h2>
          <RouterLink :to="{ name: 'runs', query: { state: 'failed' } }"
            >View all</RouterLink
          >
        </header>
        <ul v-if="data.failures.items.length" class="failure-list">
          <li v-for="run in data.failures.items" :key="run.id">
            <i class="pi pi-times-circle" aria-hidden="true"></i>
            <div>
              <RouterLink :to="{ name: 'run', params: { id: run.id } }">{{
                run.name || "Run " + run.id.slice(0, 8)
              }}</RouterLink>
              <small>{{ timestamp(run.finished_at || run.created_at) }}</small>
            </div>
          </li>
        </ul>
        <LoadState v-else empty="No failed pipelines." />
      </section>
    </div>
  </template>
</template>
