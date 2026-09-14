import { defineStore } from "pinia";
import { ref } from "vue";
import { api, ApiError, type Job } from "../lib/api";

export function canRetry(job: Job | undefined, cancelled: boolean): boolean {
  return (
    !!job &&
    job.state === "failed" &&
    job.attempt > 0 &&
    !cancelled &&
    job.failure_kind !== "cancelled"
  );
}

export const useRetryStore = defineStore("retry", () => {
  const keys = new Map<string, string>();
  const pending = ref(new Set<string>());
  const requests = new Map<string, Promise<Job>>();

  function retry(job: string, signal?: AbortSignal): Promise<Job> {
    const current = requests.get(job);
    if (current) return current;
    const key = keys.get(job) ?? crypto.randomUUID();
    keys.set(job, key);
    pending.value.add(job);
    const result = api
      .retry(job, key, signal)
      .then((updated) => {
        keys.delete(job);
        return updated;
      })
      .catch((error: unknown) => {
        if (
          error instanceof ApiError &&
          error.status < 500 &&
          error.status !== 429
        )
          keys.delete(job);
        throw error;
      })
      .finally(() => {
        pending.value.delete(job);
        requests.delete(job);
      });
    requests.set(job, result);
    return result;
  }

  return { pending, retry };
});
