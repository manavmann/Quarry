<script setup lang="ts">
import Tag from "primevue/tag";
import type { State } from "../lib/api";

defineProps<{ state: State }>();
</script>

<template>
  <Tag :class="['status', 'status-' + state]">
    <span class="status-dot" aria-hidden="true"></span>
    {{ state }}
  </Tag>
</template>
