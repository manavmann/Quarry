import { computed, ref, watch } from "vue";
import { api, type LogChunk } from "./api";
import { usePolling } from "./polling";

export class LogDecoder {
  private decoder = new TextDecoder();
  private last = 0;

  append(chunks: LogChunk[]): string {
    let text = "";
    for (const chunk of chunks) {
      if (chunk.seq <= this.last) continue;
      const bytes = Uint8Array.from(atob(chunk.data), (value) =>
        value.charCodeAt(0),
      );
      text += this.decoder.decode(bytes, { stream: true });
      this.last = chunk.seq;
    }
    return text;
  }

  finish(): string {
    return this.decoder.decode();
  }
}

export function useJobLogs(job: () => string, attempt: () => number) {
  let cursor: string | null = null;
  let decoder = new LogDecoder();
  const text = ref("");
  const complete = ref(false);
  const truncated = ref(false);
  const stream = usePolling(async (signal) => {
    if (complete.value || attempt() < 1 || !job()) return false;
    for (;;) {
      const before = cursor;
      const result = await api.logs(job(), attempt(), cursor, signal);
      if (signal.aborted) return false;
      if (result.attempt !== attempt())
        throw new Error("The log response belongs to another attempt.");
      if (
        result.has_more &&
        (!result.next_cursor || result.next_cursor === before)
      ) {
        throw new Error("The log cursor did not advance.");
      }
      text.value += decoder.append(result.items);
      truncated.value = result.truncated;
      cursor = result.next_cursor;
      if (result.complete) {
        text.value += decoder.finish();
        complete.value = true;
        return false;
      }
      if (!result.has_more) return true;
    }
  }, 850);
  watch(
    [job, attempt],
    () => {
      cursor = null;
      decoder = new LogDecoder();
      text.value = "";
      complete.value = false;
      truncated.value = false;
      stream.reset();
    },
    { immediate: true, flush: "sync" },
  );

  const preview = computed(() => text.value.slice(-300000));
  return { text, preview, complete, truncated, ...stream };
}
