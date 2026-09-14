<script setup lang="ts">
import Button from "primevue/button";
import ProgressSpinner from "primevue/progressspinner";
import { message } from "../lib/polling";

defineProps<{ loading?: boolean; error?: unknown; empty?: string }>();
defineEmits<{ refresh: [] }>();
</script>

<template>
  <div v-if="error" class="load-state error-state" role="alert">
    <i class="pi pi-exclamation-circle" aria-hidden="true"></i>
    <p>{{ message(error) }}</p>
    <Button
      label="Try again"
      size="small"
      severity="secondary"
      outlined
      @click="$emit('refresh')"
    />
  </div>
  <div v-else-if="loading" class="load-state" role="status">
    <ProgressSpinner aria-hidden="true" style="width: 20px; height: 20px" />
    <p>Loading</p>
  </div>
  <div v-else-if="empty" class="load-state" role="status">
    <p>{{ empty }}</p>
  </div>
</template>
