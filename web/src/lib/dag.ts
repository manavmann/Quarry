import type { Job } from "./api";

export function dependencies(job: Job): string[] {
  return job.spec.Needs ?? job.spec.needs ?? [];
}

export function layoutDag(jobs: Job[]) {
  const positions = new Map<string, { x: number; y: number; job: Job }>();
  const depth = new Map<string, number>();
  const known = new Set(jobs.map((job) => job.name));
  const left = new Set(jobs);
  while (left.size) {
    let changed = false;
    for (const job of left) {
      const needs = dependencies(job).filter((name) => known.has(name));
      if (needs.some((name) => !depth.has(name))) continue;
      depth.set(
        job.name,
        Math.max(0, ...needs.map((name) => depth.get(name)! + 1)),
      );
      left.delete(job);
      changed = true;
    }
    if (!changed) {
      for (const job of left) depth.set(job.name, 0);
      break;
    }
  }
  const rows = new Map<number, number>();
  for (const job of jobs) {
    const column = depth.get(job.name) ?? 0;
    const row = rows.get(column) ?? 0;
    positions.set(job.name, { x: 12 + column * 234, y: 12 + row * 94, job });
    rows.set(column, row + 1);
  }
  const nodes = [...positions.values()];
  const edges = jobs.flatMap((job) =>
    dependencies(job).flatMap((name) => {
      const from = positions.get(name);
      const to = positions.get(job.name);
      return from && to ? [{ from, to }] : [];
    }),
  );
  return {
    nodes,
    edges,
    width: Math.max(240, ...nodes.map((node) => node.x + 212)),
    height: Math.max(104, ...nodes.map((node) => node.y + 83)),
  };
}
