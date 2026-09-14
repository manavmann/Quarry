<script setup lang="ts">
import { computed } from "vue";
import { allPages, api } from "../lib/api";
import { duration, timestamp } from "../lib/format";
import { useResource } from "../lib/polling";
import { dependencies } from "../lib/dag";
import EventsList from "../components/EventsList.vue";
import JobDag from "../components/JobDag.vue";
import LoadState from "../components/LoadState.vue";
import StatusBadge from "../components/StatusBadge.vue";

const props = defineProps<{ id: string }>();
const resource = useResource(
  () => props.id,
  async (signal) => {
    const run = props.id;
    const [summary, jobs, events, workers] = await Promise.all([
      api.run(run, signal),
      allPages((cursor) => api.jobs(run, cursor, signal)),
      allPages((cursor) => api.events(run, cursor, signal)),
      allPages((cursor) => api.workers(cursor, signal)),
    ]);
    return { summary, jobs, events: events.reverse(), workers };
  },
);
const data = resource.data;
const names = computed(() =>
  Object.fromEntries(data.value?.jobs.map((job) => [job.id, job.name]) ?? []),
);
const workerNames = computed(() =>
  Object.fromEntries(
    data.value?.workers.map((worker) => [worker.id, worker.name]) ?? [],
  ),
);
</script>

<template>
  <nav class="breadcrumbs" aria-label="Breadcrumb">
    <RouterLink to="/runs">Pipeline runs</RouterLink
    ><i class="pi pi-angle-right" aria-hidden="true"></i>
    <span class="mono">#{{ id.slice(0, 8) }}</span>
  </nav>
  <header class="page-header">
    <div>
      <h1>{{ data?.summary.name || "Pipeline run" }}</h1>
      <p v-if="data">
        {{ data.summary.ref || data.summary.trigger }} ·
        {{ timestamp(data.summary.created_at) }}
      </p>
    </div>
    <StatusBadge v-if="data" :state="data.summary.state" />
  </header>
  <LoadState
    v-if="resource.error.value || !data"
    :error="resource.error.value"
    :loading="!data"
    @refresh="resource.refresh"
  />
  <template v-if="data">
    <div class="facts">
      <div>
        <small>Jobs</small><strong>{{ data.jobs.length }}</strong>
      </div>
      <div>
        <small>Started</small
        ><strong>{{ timestamp(data.summary.started_at) }}</strong>
      </div>
      <div>
        <small>Duration</small
        ><strong>{{
          duration(data.summary.started_at, data.summary.finished_at)
        }}</strong>
      </div>
      <div>
        <small>Finished</small
        ><strong>{{ timestamp(data.summary.finished_at) }}</strong>
      </div>
    </div>
    <section class="panel spaced" aria-labelledby="graph-heading">
      <header class="panel-header">
        <h2 id="graph-heading">Dependency graph</h2>
      </header>
      <JobDag :jobs="data.jobs" />
    </section>
    <div class="detail-grid">
      <section class="panel">
        <header class="panel-header"><h2>Jobs</h2></header>
        <div class="table-wrap">
          <table aria-label="Run jobs">
            <thead>
              <tr>
                <th scope="col">Job</th>
                <th scope="col">State</th>
                <th scope="col">Attempt</th>
                <th scope="col">Worker</th>
              </tr>
            </thead>
            <tbody>
              <tr v-for="job in data.jobs" :key="job.id">
                <td class="primary-cell">
                  <RouterLink :to="{ name: 'job', params: { id: job.id } }">{{
                    job.name
                  }}</RouterLink>
                  <small v-if="dependencies(job).length"
                    >After {{ dependencies(job).join(", ") }}</small
                  >
                </td>
                <td><StatusBadge :state="job.state" /></td>
                <td class="mono">
                  {{ job.attempt ? job.attempt + "/" + job.max_attempts : "—" }}
                </td>
                <td class="mono">
                  {{ workerNames[job.runner_id || ""] || job.runner_id || "—" }}
                </td>
              </tr>
            </tbody>
          </table>
        </div>
      </section>
      <section class="panel">
        <header class="panel-header"><h2>Pipeline events</h2></header>
        <EventsList :events="data.events" :names="names" />
      </section>
    </div>
  </template>
</template>
