<script setup lang="ts">
import { ref } from "vue";
import Button from "primevue/button";
import Dialog from "primevue/dialog";
import { allPages, api, type Worker } from "../lib/api";
import { useResource } from "../lib/polling";
import { timestamp } from "../lib/format";
import LoadState from "../components/LoadState.vue";
import StatusBadge from "../components/StatusBadge.vue";
import PageNav from "../components/PageNav.vue";

defineOptions({ name: "WorkerFleet" });

const cursor = ref<string | null>(null);
const previous = ref<(string | null)[]>([]);
const worker = ref<Worker>();
const show = ref(false);
const resource = useResource(
  () => cursor.value,
  (signal) => api.workers(cursor.value, signal),
);
const assignments = useResource(
  () => (show.value ? worker.value?.id : undefined),
  (signal) => {
    const id = show.value ? worker.value?.id : undefined;
    return id
      ? allPages((cursor) => api.assignments(id, cursor, signal))
      : Promise.resolve([]);
  },
);
const data = resource.data;
function next() {
  if (!data.value?.next_cursor) return;
  previous.value.push(cursor.value);
  cursor.value = data.value.next_cursor;
}
function prev() {
  cursor.value = previous.value.pop() ?? null;
}
function inspect(row: Worker) {
  worker.value = row;
  show.value = true;
}
</script>

<template>
  <header class="page-header">
    <div>
      <h1>Workers</h1>
      <p>Fleet availability, capacity, and current assignments</p>
    </div>
  </header>
  <section class="panel">
    <LoadState
      v-if="resource.error.value || !data"
      :error="resource.error.value"
      :loading="!data"
      @refresh="resource.refresh"
    />
    <template v-if="data">
      <div v-if="data.items.length" class="table-wrap">
        <table aria-label="Worker fleet">
          <thead>
            <tr>
              <th scope="col">Worker</th>
              <th scope="col">Status</th>
              <th scope="col">Active / capacity</th>
              <th scope="col">Labels</th>
              <th scope="col">Heartbeat</th>
              <th scope="col">Last contact</th>
              <th scope="col">Version</th>
            </tr>
          </thead>
          <tbody>
            <tr v-for="row in data.items" :key="row.id">
              <td class="primary-cell">
                <strong>{{ row.name }}</strong><small class="mono">{{
                  row.id
                }}</small>
              </td>
              <td><StatusBadge :state="row.state" /></td>
              <td>
                <Button
                  :label="row.active_jobs + ' / ' + row.capacity"
                  text
                  size="small"
                  :aria-label="'View assignments for ' + row.name"
                  @click="inspect(row)"
                />
              </td>
              <td>
                <span
                  v-for="(value, key) in row.labels"
                  :key="key"
                  class="chip mono"
                  >{{ key }}={{ value }}</span
                >
              </td>
              <td>{{ timestamp(row.last_heartbeat_at) }}</td>
              <td>{{ timestamp(row.last_seen_at) }}</td>
              <td class="mono">{{ row.version || "—" }}</td>
            </tr>
          </tbody>
        </table>
      </div>
      <LoadState v-else empty="No workers have registered." />
      <PageNav
        :previous="previous.length > 0"
        :next="data.has_more"
        @prev="prev"
        @next="next"
      />
    </template>
  </section>
  <Dialog
    v-model:visible="show"
    modal
    :header="(worker?.name || 'Worker') + ' assignments'"
    class="retry-dialog"
  >
    <LoadState
      v-if="assignments.error.value || !assignments.data.value"
      :error="assignments.error.value"
      :loading="!assignments.data.value"
      @refresh="assignments.refresh"
    />
    <ul v-else-if="assignments.data.value.length" class="assignment-list">
      <li v-for="job in assignments.data.value" :key="job.id">
        <RouterLink :to="{ name: 'job', params: { id: job.id } }">{{
          job.name
        }}</RouterLink><StatusBadge :state="job.state" />
      </li>
    </ul>
    <p v-else>No active assignments.</p>
  </Dialog>
</template>
