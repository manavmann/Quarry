import { execFileSync } from "node:child_process";
import { fileURLToPath } from "node:url";
import { test, expect, request } from "@playwright/test";

const root = fileURLToPath(new URL("../..", import.meta.url));
const browserURL = process.env.QUARRY_E2E_DASHBOARD;
let backend;
let release;
let success;
let dailyPrefix;

function job(name, commands, needs = []) {
  return { name, commands, needs };
}

async function submit(name, jobs) {
  const yaml = [
    "name: " + JSON.stringify(name),
    "jobs:",
    ...jobs.flatMap(({ name, commands, needs }) => [
      "  - name: " + name,
      "    image: alpine:3.20",
      "    needs: " + JSON.stringify(needs),
      "    steps:",
      ...commands.map((command) => "      - " + JSON.stringify(command)),
    ]),
  ].join("\n");
  const response = await backend.post("/api/runs", {
    data: yaml,
    headers: { "Content-Type": "text/plain" },
  });
  expect(response.status(), await response.text()).toBe(201);
  return response.json();
}

async function read(path) {
  const response = await backend.get(path);
  expect(response.ok()).toBe(true);
  return response.json();
}

async function waitRun(id, state) {
  await expect
    .poll(async () => (await read("/api/runs/" + id)).run.state)
    .toBe(state);
}

const build = job("build", ["echo build-ready"]);
const unit = job(
  "unit-tests",
  ['echo "Unit test output"; test "$QUARRY_ATTEMPT" -gt 1 || exit 7'],
  ["build"],
);
const lint = job("lint", ["echo check-complete"], ["build"]);
const publish = job(
  "publish",
  ["echo publish-succeeded"],
  ["unit-tests", "lint"],
);

test.beforeAll(async ({}, info) => {
  backend = await request.newContext({
    baseURL: process.env.QUARRY_E2E_API,
    extraHTTPHeaders: {
      Authorization: "Bearer " + process.env.QUARRY_API_TOKEN,
    },
  });
  const browser = info.project.name;
  dailyPrefix = "Daily build " + browser + " suite " + info.workerIndex;
  release = await submit("Release candidate " + browser, [
    build,
    unit,
    lint,
    publish,
  ]);
  success = await submit("Publish tools " + browser, [
    build,
    job("lint", ["echo lint-ready"], ["build"]),
  ]);
  for (let i = 1; i <= 14; i++) {
    await submit(dailyPrefix + " " + String(i).padStart(2, "0"), [
      job("check", ["true"]),
    ]);
  }
  await waitRun(release.run.id, "failed");
  await waitRun(success.run.id, "succeeded");
});

test.afterAll(async () => {
  await backend?.dispose();
});

test("overview authenticates, shows real totals, and pages and filters activity", async ({
  page,
}) => {
  const anonymous = await fetch(browserURL + "/api/overview", {
    redirect: "manual",
  });
  expect(anonymous.status).toBe(401);
  expect(anonymous.headers.get("www-authenticate")).toMatch(/^Basic/);
  await anonymous.arrayBuffer();
  await page.goto("/");
  await expect(
    page.getByRole("heading", { name: "Operations overview" }),
  ).toBeVisible();
  const counts = await read("/api/overview");
  await expect(
    page.locator(".metric").filter({ hasText: "Available workers" }),
  ).toContainText(String(counts.runners.online));
  await expect(
    page.locator(".metric").filter({ hasText: "Failed pipelines" }),
  ).toContainText(String(counts.runs.failed));
  await expect(
    page.getByRole("heading", { name: "Recent failures" }),
  ).toBeVisible();
  const activity = page.getByRole("region", { name: "Recent activity" });
  const rows = activity
    .getByRole("row")
    .filter({ has: page.getByRole("link") });
  const next = activity.getByRole("button", { name: "Next" });
  const previous = activity.getByRole("button", { name: "Previous" });
  await expect(rows).toHaveCount(8);
  const first = await rows.first().getByRole("link").getAttribute("href");
  expect(first).toBeTruthy();
  await next.click();
  await expect(rows).toHaveCount(8);
  await expect(rows.first().getByRole("link")).not.toHaveAttribute(
    "href",
    first,
  );
  await previous.click();
  await expect(rows.first().getByRole("link")).toHaveAttribute("href", first);
  await next.click();
  await activity.getByLabel("Status").selectOption("failed");
  await expect(
    activity.getByRole("link", { name: release.run.name, exact: true }),
  ).toBeVisible();
  await expect(previous).toBeDisabled();
  for (const row of await rows.all())
    await expect(row.getByRole("cell").nth(1)).toHaveText("failed");
});

test("run search and next page use real server cursors", async ({ page }) => {
  await page.goto("/runs");
  await page.getByLabel("Search pipelines").fill(dailyPrefix);
  await page.getByRole("button", { name: "Search" }).click();
  const rows = page
    .getByRole("table", { name: "Pipeline runs" })
    .locator("tbody tr");
  await expect(rows).toHaveCount(12);
  const first = await rows.allTextContents();
  await page.getByRole("button", { name: "Next" }).click();
  await expect(rows).toHaveCount(2);
  for (const row of await rows.allTextContents())
    expect(first).not.toContain(row);
  await expect(page.getByRole("button", { name: "Next" })).toBeDisabled();
  await page.getByRole("button", { name: "Previous" }).click();
  await expect(rows).toHaveCount(12);
});

test("pipeline graph exposes real dependencies and navigates to a job", async ({
  page,
}) => {
  await page.goto("/runs/" + release.run.id);
  await expect(
    page.getByRole("heading", { name: "Dependency graph" }),
  ).toBeVisible();
  await expect(page.locator(".dag-node")).toHaveCount(4);
  await expect(
    page.getByRole("link", {
      name: /publish, skipped; dependencies: unit-tests, lint/,
    }),
  ).toBeVisible();
  await page
    .getByRole("link", { name: /unit-tests, failed; dependencies: build/ })
    .click();
  await expect(
    page.getByRole("heading", { name: "unit-tests", exact: true }),
  ).toBeVisible();
});

test("a running job streams actual container output and drains", async ({
  page,
}) => {
  const fixture = await submit("Streaming output", [
    job("stream", [
      'echo "container live marker"; sleep 8; echo "container completion marker"',
    ]),
  ]);
  await page.goto("/jobs/" + fixture.jobs[0].id);
  await expect(page.locator(".page-header .status")).toHaveText("running");
  const log = page.getByLabel("Container output");
  await expect(log).toContainText("container live marker");
  await page.getByRole("button", { name: "Pause autoscroll" }).click();
  await expect(
    page.getByRole("button", { name: "Resume autoscroll" }),
  ).toHaveAttribute("aria-pressed", "false");
  await expect(log).toContainText("container completion marker");
  await expect(page.getByText("Output complete")).toBeVisible();
});

test("retry confirmation recovers downstream jobs and keeps old logs", async ({
  page,
}) => {
  const fixture = await submit("Retry exercise", [build, unit, lint, publish]);
  await waitRun(fixture.run.id, "failed");
  const id = fixture.jobs.find((item) => item.name === "unit-tests").id;
  await page.goto("/jobs/" + id);
  await page.getByRole("button", { name: "Retry job" }).click();
  const dialog = page.getByRole("dialog", { name: "Retry failed job?" });
  await expect(dialog).toBeVisible();
  await dialog.getByRole("button", { name: "Cancel" }).click();
  expect((await read("/api/jobs/" + id)).attempt).toBe(1);
  await page.getByRole("button", { name: "Retry job" }).click();
  await dialog.getByRole("button", { name: "Confirm retry" }).click();
  await expect(page.getByText("Retry queued.", { exact: false })).toBeVisible();
  await waitRun(fixture.run.id, "succeeded");
  await expect(page.locator(".page-header .status")).toHaveText("succeeded");
  await page.getByLabel("Log attempt").selectOption("1");
  await expect(page.getByLabel("Container output")).toContainText(
    "Unit test output",
  );
  await expect(
    page.getByRole("table", { name: "Attempt history" }).getByText("failed"),
  ).toBeVisible();
  await page.reload();
  await expect(page.getByLabel("Log attempt")).toHaveValue("1");
  await page.goto("/runs/" + fixture.run.id);
  await expect(
    page.getByRole("link", { name: /publish, succeeded; dependencies:/ }),
  ).toBeVisible();
});

test("the same-origin retry API replays the first response without an extra attempt", async ({
  page,
}) => {
  const fixture = await submit("Duplicate retry", [
    job("compile", ['test "$QUARRY_ATTEMPT" -gt 1']),
  ]);
  await waitRun(fixture.run.id, "failed");
  const id = fixture.jobs[0].id;
  await page.goto("/jobs/" + id);
  const key = "duplicate-" + id;
  const send = () =>
    page.evaluate(
      async ({ id, key }) => {
        const response = await fetch("/api/jobs/" + id + "/retry", {
          method: "POST",
          headers: { "Idempotency-Key": key, "X-Quarry-Request": "dashboard" },
        });
        return [response.status, await response.text()];
      },
      { id, key },
    );
  const initial = await send();
  expect(initial[0]).toBe(202);
  await waitRun(fixture.run.id, "succeeded");
  expect(await send()).toEqual(initial);
  const history = await read("/api/jobs/" + id + "/attempts");
  expect(history.items.map((row) => row.attempt)).toEqual([2, 1]);
});

test("worker fleet lists actual active assignments", async ({ page }) => {
  const fixture = await submit("Fleet activity", [
    job("assigned-task", ["sleep 12"]),
  ]);
  const id = fixture.jobs[0].id;
  await expect
    .poll(async () => (await read("/api/jobs/" + id)).state)
    .toBe("running");
  const running = await read("/api/jobs/" + id);
  const worker = (await read("/api/runners")).items.find(
    (row) => row.id === running.runner_id,
  );
  await page.goto("/workers");
  await expect(
    page.getByRole("table", { name: "Worker fleet" }).locator("tbody tr"),
  ).toHaveCount(3);
  await page
    .getByRole("button", { name: "View assignments for " + worker.name })
    .click();
  await expect(
    page.getByRole("dialog").getByRole("link", { name: "assigned-task" }),
  ).toBeVisible();
});

test("connection loss is visible and a subsequent fetch recovers", async ({
  page,
}) => {
  await page.route("**/api/overview", (route) => route.abort());
  await page.goto("/");
  await expect(page.getByRole("alert")).toBeVisible();
  await page.unroute("**/api/overview");
  await page.getByRole("button", { name: "Try again" }).click();
  await expect(
    page.getByRole("heading", { name: "Recent activity" }),
  ).toBeVisible();
  await page.reload();
  await expect(
    page.getByRole("heading", { name: "Recent activity" }),
  ).toBeVisible();
});

test("worker SIGKILL leads to a replacement worker and a fresh attempt", async ({
  page,
}) => {
  const fixture = await submit("Worker loss demo", [
    job("recover", [
      'echo "Docker attempt $QUARRY_ATTEMPT"; if [ "$QUARRY_ATTEMPT" -eq 1 ]; then sleep 180; fi',
    ]),
  ]);
  const id = fixture.jobs[0].id;
  await page.goto("/jobs/" + id);
  await expect(page.getByLabel("Container output")).toContainText(
    "Docker attempt 1",
  );
  const old = await read("/api/jobs/" + id);
  const worker = (await read("/api/runners")).items.find(
    (row) => row.id === old.runner_id,
  );
  const service = worker.name.replace(/^e2e-/, "");
  expect(service).toMatch(/^runner-[123]$/);
  const compose = [
    "compose",
    "-p",
    "quarry-e2e",
    "-f",
    "deploy/docker-compose.yml",
  ];
  try {
    execFileSync("docker", [...compose, "kill", service], {
      cwd: root,
      stdio: "pipe",
    });
    await expect(page.getByLabel("Container output")).toContainText(
      "Docker attempt 2",
      { timeout: 45000 },
    );
    const replacement = await read("/api/jobs/" + id);
    expect(replacement.attempt).toBe(2);
    expect(replacement.runner_id).not.toBe(old.runner_id);
    expect(
      (await read("/api/runs/" + fixture.run.id + "/events")).items.some(
        (event) =>
          event.type === "job.requeued" &&
          event.detail.failure_kind === "lost_runner",
      ),
    ).toBe(true);
  } finally {
    execFileSync("docker", [...compose, "start", "--wait", service], {
      cwd: root,
      stdio: "pipe",
    });
  }
});

test("unknown direct paths and resources show recovery routes", async ({
  page,
}) => {
  await page.goto("/not-a-dashboard-route");
  await expect(
    page.getByRole("heading", { name: "Page not found" }),
  ).toBeVisible();
  await page.getByRole("link", { name: "Return to overview" }).click();
  await expect(
    page.getByRole("heading", { name: "Operations overview" }),
  ).toBeVisible();
  await page.goto("/jobs/missing");
  await expect(page.getByRole("alert")).toContainText("could not be found");
});
