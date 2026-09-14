<script setup lang="ts">
import type { Run } from "../lib/api";
import { duration, timestamp } from "../lib/format";
import StatusBadge from "./StatusBadge.vue";

defineProps<{ rows: Run[] }>();
</script>

<template>
  <div class="table-wrap">
    <table aria-label="Pipeline runs">
      <thead>
        <tr>
          <th scope="col">Pipeline</th>
          <th scope="col">Status</th>
          <th scope="col">Created</th>
          <th scope="col">Duration</th>
          <th scope="col">Jobs</th>
        </tr>
      </thead>
      <tbody>
        <tr v-for="run in rows" :key="run.id">
          <td class="primary-cell">
            <RouterLink :to="{ name: 'run', params: { id: run.id } }">
              {{ run.name || "Run " + run.id.slice(0, 8) }}
            </RouterLink>
            <small
              ><span class="mono">#{{ run.id.slice(0, 8) }}</span
              ><template v-if="run.ref"> · {{ run.ref }}</template></small
            >
          </td>
          <td><StatusBadge :state="run.state" /></td>
          <td>{{ timestamp(run.created_at) }}</td>
          <td class="mono">{{ duration(run.started_at, run.finished_at) }}</td>
          <td class="mono">{{ run.job_count }}</td>
        </tr>
      </tbody>
    </table>
  </div>
</template>
