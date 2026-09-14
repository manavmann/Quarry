<script setup lang="ts">
import Button from "primevue/button";

defineProps<{ previous: boolean; next: boolean; busy?: boolean }>();
defineEmits<{ prev: []; next: [] }>();
</script>

<template>
  <nav class="page-controls" aria-label="Pagination">
    <Button
      label="Previous"
      icon="pi pi-chevron-left"
      size="small"
      severity="secondary"
      outlined
      :disabled="!previous || busy"
      @click="$emit('prev')"
    />
    <Button
      label="Next"
      icon="pi pi-chevron-right"
      icon-pos="right"
      size="small"
      severity="secondary"
      outlined
      :disabled="!next || busy"
      @click="$emit('next')"
    />
  </nav>
</template>
