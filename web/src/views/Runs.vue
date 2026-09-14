<script setup lang="ts">
import { ref, watch } from "vue";
import { useRoute, useRouter } from "vue-router";
import InputText from "primevue/inputtext";
import Button from "primevue/button";
import { api } from "../lib/api";
import { useResource } from "../lib/polling";
import LoadState from "../components/LoadState.vue";
import RunsTable from "../components/RunsTable.vue";
import PageNav from "../components/PageNav.vue";

defineOptions({ name: "PipelineRuns" });

const route = useRoute();
const router = useRouter();
const field = (key: string) =>
  typeof route.query[key] === "string" ? (route.query[key] as string) : "";
const search = ref("");
const state = ref("");
const backlog = ref<(string | null)[]>([]);
const resource = useResource(
  () => [field("q"), field("state"), field("cursor")].join("\n"),
  (signal) =>
    api.runs(
      {
        q: field("q"),
        state: field("state"),
        cursor: field("cursor"),
        limit: 12,
      },
      signal,
    ),
);
const data = resource.data;
watch(
  () => [field("q"), field("state")],
  ([q, filter]) => {
    search.value = q;
    state.value = filter;
    backlog.value = [];
  },
  { immediate: true },
);
function apply() {
  void router.replace({
    query: {
      q: search.value.trim() || undefined,
      state: state.value || undefined,
    },
  });
}
function next() {
  if (!data.value?.next_cursor) return;
  backlog.value.push(field("cursor") || null);
  void router.replace({
    query: { ...route.query, cursor: data.value.next_cursor },
  });
}
function prev() {
  void router.replace({
    query: { ...route.query, cursor: backlog.value.pop() || undefined },
  });
}
</script>

<template>
  <header class="page-header">
    <div>
      <h1>Pipeline runs</h1>
      <p>Search run history and inspect pipeline results</p>
    </div>
  </header>
  <section class="panel">
    <form class="filters" @submit.prevent="apply">
      <label>
        <span>Search pipelines</span>
        <InputText
          v-model="search"
          maxlength="200"
          placeholder="Name, ref, or run ID"
        />
      </label>
      <label>
        <span>Status</span>
        <select v-model="state" @change="apply">
          <option value="">All states</option>
          <option
            v-for="option in [
              'pending',
              'running',
              'succeeded',
              'failed',
              'cancelled',
            ]"
            :key="option"
          >
            {{ option }}
          </option>
        </select>
      </label>
      <Button
        type="submit"
        label="Search"
        icon="pi pi-search"
        size="small"
        severity="secondary"
        outlined
      />
    </form>
    <LoadState
      v-if="resource.error.value || !data"
      :error="resource.error.value"
      :loading="!data"
      @refresh="resource.refresh"
    />
    <template v-if="data">
      <RunsTable v-if="data.items.length" :rows="data.items" />
      <LoadState v-else empty="No pipeline runs match these filters." />
      <PageNav
        :previous="!!field('cursor')"
        :next="data.has_more"
        @prev="prev"
        @next="next"
      />
    </template>
  </section>
</template>
