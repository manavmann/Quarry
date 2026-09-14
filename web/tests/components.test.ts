import { mount } from "@vue/test-utils";
import { describe, expect, test } from "vitest";
import PrimeVue from "primevue/config";
import { layoutDag } from "../src/lib/dag";
import type { Job } from "../src/lib/api";
import LoadState from "../src/components/LoadState.vue";
import StatusBadge from "../src/components/StatusBadge.vue";

const global = { plugins: [PrimeVue] };
const job = (name: string, needs: string[] = []): Job => ({
  id: name,
  name,
  run_id: "run",
  state: "queued",
  attempt: 0,
  max_attempts: 3,
  queued_at: 10,
  spec: { Needs: needs },
});

describe("dependency layout", () => {
  test("positions a real diamond across three columns with all four edges", () => {
    const graph = layoutDag([
      job("join", ["a", "b"]),
      job("a", ["root"]),
      job("b", ["root"]),
      job("root"),
    ]);
    const nodes = Object.fromEntries(
      graph.nodes.map((node) => [node.job.name, node]),
    );
    expect(graph.edges).toHaveLength(4);
    expect(nodes.a.x).toBe(nodes.b.x);
    expect(nodes.a.y).not.toBe(nodes.b.y);
    expect(nodes.join.x).toBeGreaterThan(nodes.a.x);
    expect(nodes.a.x).toBeGreaterThan(nodes.root.x);
  });

  test("only draws edges whose endpoints were returned by the API", () => {
    const graph = layoutDag([job("root"), job("child", ["root", "missing"])]);
    expect(
      graph.edges.map(({ from, to }) => [from.job.name, to.job.name]),
    ).toEqual([["root", "child"]]);
  });

  test("malformed cyclic payloads still render each job", () => {
    const graph = layoutDag([job("a", ["b"]), job("b", ["a"])]);
    expect(graph.nodes.map((node) => node.job.name)).toEqual(["a", "b"]);
  });
});

test("status badges expose failed and offline state as text", async () => {
  const wrapper = mount(StatusBadge, { props: { state: "failed" }, global });
  expect(wrapper.text()).toBe("failed");
  expect(wrapper.classes()).toContain("status-failed");
  await wrapper.setProps({ state: "offline" });
  expect(wrapper.text()).toBe("offline");
  expect(wrapper.classes()).toContain("status-offline");
  wrapper.unmount();
});

test("loading and empty are distinct statuses", async () => {
  const wrapper = mount(LoadState, { props: { loading: true }, global });
  expect(wrapper.get('[role="status"]').text()).toBe("Loading");
  await wrapper.setProps({
    loading: false,
    empty: "No workers have registered.",
  });
  expect(wrapper.get('[role="status"]').text()).toBe(
    "No workers have registered.",
  );
  wrapper.unmount();
});

test("error state is announced and offers an explicit reconnect action", async () => {
  const wrapper = mount(LoadState, {
    props: { error: new Error("Connection lost"), loading: true },
    global,
  });
  expect(wrapper.get('[role="alert"]').text()).toContain("Connection lost");
  await wrapper.get("button").trigger("click");
  expect(wrapper.emitted("refresh")).toEqual([[]]);
  wrapper.unmount();
});
