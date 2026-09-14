<script setup lang="ts">
import { computed, ref, watchPostEffect } from "vue";
import type { Job } from "../lib/api";
import { dependencies, layoutDag } from "../lib/dag";
import { duration } from "../lib/format";
import StatusBadge from "./StatusBadge.vue";

const props = defineProps<{ jobs: Job[] }>();
const layout = computed(() => layoutDag(props.jobs));
const canvas = ref<HTMLCanvasElement>();

watchPostEffect(() => {
  const ctx = canvas.value?.getContext("2d");
  if (!ctx) return;
  ctx.clearRect(0, 0, layout.value.width, layout.value.height);
  ctx.lineWidth = 1.5;
  ctx.strokeStyle = "#586777";
  ctx.fillStyle = "#7b8da0";
  for (const { from, to } of layout.value.edges) {
    const left = from.x + 194;
    const right = to.x - 2;
    const y1 = from.y + 35;
    const y2 = to.y + 35;
    const bend = (right - left) / 2;
    ctx.beginPath();
    ctx.moveTo(left, y1);
    ctx.bezierCurveTo(left + bend, y1, right - bend, y2, right, y2);
    ctx.stroke();
    ctx.beginPath();
    ctx.moveTo(right, y2);
    ctx.lineTo(right - 5, y2 - 3);
    ctx.lineTo(right - 5, y2 + 3);
    ctx.closePath();
    ctx.fill();
  }
});
</script>

<template>
  <div class="dag-scroll">
    <div
      class="dag"
      :style="{ width: layout.width + 'px', height: layout.height + 'px' }"
      aria-label="Job dependency graph"
    >
      <canvas
        ref="canvas"
        aria-hidden="true"
        :width="layout.width"
        :height="layout.height"
      ></canvas>
      <RouterLink
        v-for="node in layout.nodes"
        :key="node.job.id"
        class="dag-node"
        :style="{ left: node.x + 'px', top: node.y + 'px' }"
        :to="{ name: 'job', params: { id: node.job.id } }"
        :aria-label="
          node.job.name +
          ', ' +
          node.job.state +
          '; dependencies: ' +
          (dependencies(node.job).join(', ') || 'none')
        "
      >
        <strong>{{ node.job.name }}</strong>
        <span class="dag-node-meta">
          <StatusBadge :state="node.job.state" />
          <small class="mono">{{
            duration(node.job.started_at, node.job.finished_at)
          }}</small>
        </span>
      </RouterLink>
    </div>
  </div>
</template>
