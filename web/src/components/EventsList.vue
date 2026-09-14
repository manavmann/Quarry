<script setup lang="ts">
import type { EventRow } from "../lib/api";
import { timestamp } from "../lib/format";

defineProps<{ events: EventRow[]; names?: Record<string, string> }>();
const label = (value: string) =>
  value.replaceAll(".", " ").replaceAll("_", " ");
</script>

<template>
  <ol v-if="events.length" class="event-list" aria-label="Events">
    <li v-for="event in events" :key="event.id">
      <i class="pi pi-circle-fill" aria-hidden="true"></i>
      <div class="event-text">
        <strong>{{ label(event.type) }}</strong>
        <small v-if="event.job_id">{{
          names?.[event.job_id] || event.job_id.slice(0, 8)
        }}</small>
      </div>
      <span
        v-if="event.detail.failure_kind || event.detail.reason"
        class="mono event-detail"
      >
        {{ event.detail.failure_kind || event.detail.reason }}
      </span>
      <time :datetime="new Date(event.created_at).toISOString()">{{
        timestamp(event.created_at)
      }}</time>
    </li>
  </ol>
  <p v-else class="empty-inline">No events recorded.</p>
</template>
