<script setup lang="ts">
import { computed, nextTick, onScopeDispose, ref, watch } from "vue";
import { useRoute, useRouter } from "vue-router";
import Button from "primevue/button";
import Dialog from "primevue/dialog";
import { allPages, api } from "../lib/api";
import { useJobLogs } from "../lib/logs";
import { bytes, duration, timestamp } from "../lib/format";
import { message, useResource } from "../lib/polling";
import { canRetry, useRetryStore } from "../stores/retry";
import EventsList from "../components/EventsList.vue";
import LoadState from "../components/LoadState.vue";
import StatusBadge from "../components/StatusBadge.vue";

const props = defineProps<{ id: string }>();
const router = useRouter();
const route = useRoute();
const retry = useRetryStore();
const confirmation = ref(false);
const feedback = ref("");
const retryError = ref("");
let retryAbort: AbortController | undefined;
const resource = useResource(
  () => props.id,
  async (signal) => {
    const id = props.id;
    const job = await api.job(id, signal);
    const [attempts, events, workers] = await Promise.all([
      allPages((cursor) => api.attempts(id, cursor, signal)),
      allPages((cursor) => api.events(job.run_id, cursor, signal)),
      allPages((cursor) => api.workers(cursor, signal)),
    ]);
    return { job, attempts, events: events.reverse(), workers };
  },
);
const data = resource.data;
const selected = computed(() => {
  const value = Number(route.query.attempt);
  if (
    Number.isSafeInteger(value) &&
    value > 0 &&
    data.value?.attempts.some((item) => item.attempt === value)
  )
    return value;
  return data.value?.job.attempt ?? 0;
});
const selectedRow = computed(() =>
  data.value?.attempts.find((item) => item.attempt === selected.value),
);
const eligible = computed(() =>
  canRetry(
    data.value?.job,
    data.value?.events.some((event) => event.type === "run.cancel_requested") ??
      false,
  ),
);
const workerNames = computed(() =>
  Object.fromEntries(
    data.value?.workers.map((worker) => [worker.id, worker.name]) ?? [],
  ),
);
const jobEvents = computed(
  () => data.value?.events.filter((event) => event.job_id === props.id) ?? [],
);
const logs = useJobLogs(
  () => props.id,
  () => selected.value,
);
const artifacts = useResource(
  () => props.id + ":" + selected.value,
  (signal) =>
    selected.value
      ? api.artifacts(props.id, selected.value, signal)
      : Promise.resolve([]),
  3000,
);
const scroll = ref<HTMLElement>();
const following = ref(true);
watch([logs.preview, following], async () => {
  await nextTick();
  if (following.value && scroll.value)
    scroll.value.scrollTop = scroll.value.scrollHeight;
});
onScopeDispose(() => retryAbort?.abort());
watch(
  () => props.id,
  () => {
    retryAbort?.abort();
    confirmation.value = false;
    retryError.value = "";
    feedback.value = "";
  },
);

function chooseAttempt(attempt?: number) {
  void router.replace({
    query: { ...route.query, attempt: attempt ? String(attempt) : undefined },
  });
}
async function confirmRetry() {
  const id = props.id;
  retryError.value = "";
  feedback.value = "";
  const controller = new AbortController();
  retryAbort = controller;
  try {
    await retry.retry(id, controller.signal);
    if (controller.signal.aborted) return;
    confirmation.value = false;
    feedback.value = "Retry queued. The next worker will start a new attempt.";
    chooseAttempt();
    resource.reset();
  } catch (error) {
    if (!controller.signal.aborted) retryError.value = message(error);
  }
}
function download() {
  const href = URL.createObjectURL(
    new Blob([logs.text.value], { type: "text/plain" }),
  );
  const link = document.createElement("a");
  link.href = href;
  link.download =
    (data.value?.job.name || "job") + "-attempt-" + selected.value + ".log";
  link.click();
  setTimeout(() => URL.revokeObjectURL(href), 1000);
}
</script>

<template>
  <nav class="breadcrumbs" aria-label="Breadcrumb">
    <RouterLink to="/runs">Pipeline runs</RouterLink>
    <template v-if="data">
      <i class="pi pi-angle-right" aria-hidden="true"></i>
      <RouterLink :to="{ name: 'run', params: { id: data.job.run_id } }"
        >Run #{{ data.job.run_id.slice(0, 8) }}</RouterLink
      >
    </template>
    <i class="pi pi-angle-right" aria-hidden="true"></i><span>Job</span>
  </nav>
  <header class="page-header">
    <div>
      <h1>{{ data?.job.name || "Job detail" }}</h1>
      <p class="mono">Job #{{ id }}</p>
    </div>
    <div v-if="data" class="header-actions">
      <StatusBadge :state="data.job.state" />
      <Button
        v-if="eligible"
        label="Retry job"
        icon="pi pi-refresh"
        size="small"
        @click="confirmation = true"
      />
    </div>
  </header>
  <p v-if="feedback" class="success-message" role="status">{{ feedback }}</p>
  <LoadState
    v-if="resource.error.value || !data"
    :error="resource.error.value"
    :loading="!data"
    @refresh="resource.refresh"
  />
  <template v-if="data">
    <div class="facts">
      <div>
        <small>Current attempt</small
        ><strong>{{ data.job.attempt }} / {{ data.job.max_attempts }}</strong>
      </div>
      <div>
        <small>Worker</small
        ><strong>{{
          workerNames[data.job.runner_id || ""] || data.job.runner_id || "—"
        }}</strong>
      </div>
      <div>
        <small>Started</small
        ><strong>{{ timestamp(data.job.started_at) }}</strong>
      </div>
      <div>
        <small>Duration</small
        ><strong>{{
          duration(data.job.started_at, data.job.finished_at)
        }}</strong>
      </div>
      <div>
        <small>Exit code</small><strong>{{ data.job.exit_code ?? "—" }}</strong>
      </div>
    </div>
    <p v-if="data.job.failure_kind" class="failure-message">
      <strong>{{ data.job.failure_kind }}</strong><span v-if="data.job.error">
        · {{ data.job.error }}</span
      >
    </p>
    <section class="panel logs-panel">
      <header class="panel-header">
        <div>
          <h2>Job logs</h2>
          <small v-if="selectedRow"
            >Attempt {{ selected }} · {{ selectedRow.state }}</small
          >
        </div>
        <div class="header-actions">
          <select
            aria-label="Log attempt"
            :value="route.query.attempt ?? ''"
            @change="
              chooseAttempt(
                Number(($event.target as HTMLSelectElement).value) || undefined,
              )
            "
          >
            <option value="">Latest attempt</option>
            <option
              v-for="a in data.attempts"
              :key="a.attempt"
              :value="a.attempt"
            >
              Attempt {{ a.attempt }}
            </option>
          </select>
          <Button
            :label="following ? 'Pause autoscroll' : 'Resume autoscroll'"
            :icon="following ? 'pi pi-pause' : 'pi pi-play'"
            size="small"
            severity="secondary"
            text
            :aria-pressed="following"
            @click="following = !following"
          />
          <Button
            label="Download log"
            icon="pi pi-download"
            size="small"
            severity="secondary"
            text
            :disabled="!logs.text.value"
            @click="download"
          />
        </div>
      </header>
      <LoadState
        v-if="logs.error.value"
        :error="logs.error.value"
        @refresh="logs.refresh"
      />
      <p v-if="logs.truncated.value" class="log-note">
        Output reached the server’s storage limit.
      </p>
      <p
        v-if="logs.text.value.length > logs.preview.value.length"
        class="log-note"
      >
        Showing the latest output. Download the log for its full retained
        contents.
      </p>
      <div
        ref="scroll"
        class="log-output"
        aria-label="Container output"
        tabindex="0"
      >
        <pre v-if="logs.preview.value">{{ logs.preview.value }}</pre>
        <p v-else>
          {{
            !selected
              ? "This job has not started."
              : logs.complete.value
                ? "This attempt produced no output."
                : "Waiting for container output…"
          }}
        </p>
      </div>
      <footer class="log-footer" aria-live="polite">
        {{
          logs.complete.value
            ? "Output complete"
            : selected
              ? "Following attempt " + selected
              : "No running attempt"
        }}
      </footer>
    </section>
    <div class="detail-grid">
      <section class="panel">
        <header class="panel-header"><h2>Attempt history</h2></header>
        <div class="table-wrap" v-if="data.attempts.length">
          <table aria-label="Attempt history">
            <thead>
              <tr>
                <th scope="col">Attempt</th>
                <th scope="col">State</th>
                <th scope="col">Worker</th>
                <th scope="col">Outcome</th>
              </tr>
            </thead>
            <tbody>
              <tr v-for="a in data.attempts" :key="a.attempt">
                <td>
                  <button
                    class="inline-link mono"
                    :aria-pressed="selected === a.attempt"
                    @click="chooseAttempt(a.attempt)"
                  >
                    Attempt {{ a.attempt }}
                  </button>
                </td>
                <td><StatusBadge :state="a.state" /></td>
                <td class="mono">
                  {{ workerNames[a.runner_id || ""] || a.runner_id || "—" }}
                </td>
                <td>
                  {{ a.failure_kind || duration(a.started_at, a.finished_at)
                  }}<small v-if="a.error">{{ a.error }}</small>
                </td>
              </tr>
            </tbody>
          </table>
        </div>
        <p v-else class="empty-inline">No attempts yet.</p>
      </section>
      <section class="panel">
        <header class="panel-header">
          <h2>Artifacts</h2>
          <small v-if="selected">Attempt {{ selected }}</small>
        </header>
        <LoadState
          v-if="artifacts.error.value"
          :error="artifacts.error.value"
          @refresh="artifacts.refresh"
        />
        <ul v-else-if="artifacts.data.value?.length" class="artifact-list">
          <li v-for="file in artifacts.data.value" :key="file.path">
            <a :href="api.artifactUrl(id, selected, file.path)" download
              ><i class="pi pi-download" aria-hidden="true"></i>
              {{ file.path }}</a
            >
            <span>{{ bytes(file.size_bytes) }}</span>
          </li>
        </ul>
        <p v-else class="empty-inline">No artifacts for this attempt.</p>
      </section>
    </div>
    <section class="panel spaced">
      <header class="panel-header"><h2>Job events</h2></header>
      <EventsList :events="jobEvents" />
    </section>
  </template>
  <Dialog
    v-model:visible="confirmation"
    modal
    header="Retry failed job?"
    :closable="!retry.pending.has(id)"
    :close-on-escape="!retry.pending.has(id)"
    class="retry-dialog"
  >
    <p>
      A worker will start a new attempt. Unblocked downstream jobs can resume.
    </p>
    <p v-if="retryError" class="failure-message" role="alert">
      {{ retryError }}
    </p>
    <template #footer>
      <Button
        label="Cancel"
        severity="secondary"
        text
        :disabled="retry.pending.has(id)"
        @click="confirmation = false"
      />
      <Button
        label="Confirm retry"
        icon="pi pi-refresh"
        :loading="retry.pending.has(id)"
        @click="confirmRetry"
      />
    </template>
  </Dialog>
</template>
