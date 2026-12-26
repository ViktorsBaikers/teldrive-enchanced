import { expect, type Page, test } from "@playwright/test";
import { signIn } from "./fixtures/signed-in";

const at = (minute: number) => new Date(Date.UTC(2026, 11, 26, 12, minute)).toISOString();

function check(id: string, status: string, userId = 1001, output?: Record<string, unknown>) {
  return {
    id,
    status,
    type: "library_check",
    queue: "checks",
    attempt: status === "available" ? 0 : 1,
    maxAttempts: 3,
    priority: 3,
    tags: [],
    args: { user_id: userId },
    errors: [],
    attemptedBy: [],
    createdAt: at(0),
    scheduledAt: at(0),
    startedAt: at(1),
    completedAt: status === "completed" ? at(30) : undefined,
    output,
  };
}

const progress = {
  channels: 3,
  channelsDone: 1,
  failedChannels: 0,
  parts: 1000,
  scanned: 250,
  lost: 0,
  found: 0,
  brokenFiles: 0,
};

const channel = (id: number, name: string, usedParts: number, extra = {}) => ({
  channelId: id,
  id,
  name,
  selected: false,
  health: "healthy",
  createdAt: at(0),
  partCount: 10,
  storedBytes: 10,
  usedParts,
  partLimit: 1000,
  autoCreate: false,
  ...extra,
});

async function install(page: Page, channels = [channel(1, "Films", 100)]) {
  const state = { tasks: [] as ReturnType<typeof check>[], refuse: false, starts: 0 };
  await signIn(page, (request, route, url) => {
    if (request === "GET /v1/storage/stats")
      return route.fulfill({
        json: {
          summary: {
            logicalBytes: 0,
            activeFiles: 0,
            activeFolders: 0,
            trashedFiles: 0,
            trashBytes: 0,
          },
          growth: [],
          categories: [],
          channels,
          activity: [],
          cleanup: {
            trashBytes: 0,
            staleUploadBytes: 0,
            staleUploads: 0,
            totalReclaimableBytes: 0,
          },
        },
      });
    if (request === "GET /v1/channels") return route.fulfill({ json: { items: channels } });
    if (request === "GET /v1/jobs") {
      expect(url.searchParams.get("type")).toBe("library_check");
      return route.fulfill({ json: { tasks: state.tasks } });
    }
    if (request === "POST /v1/storage/check") {
      state.starts++;
      if (state.refuse) {
        state.tasks = [check("8", "running")];
        return route.fulfill({
          status: 409,
          json: { error: { code: "library_check_running", message: "private detail" } },
        });
      }
      const task = check("9", "available");
      state.tasks = [task, ...state.tasks];
      return route.fulfill({ status: 202, json: task });
    }
    if (request.startsWith("GET /v1/jobs/"))
      return route.fulfill({ json: state.tasks.find((task) => request.endsWith(`/${task.id}`)) });
    return route.fulfill({ status: 404, json: {} });
  });
  return state;
}

test("the storage page starts one library check and leads to its task", async ({ page }) => {
  const state = await install(page);
  state.tasks = [check("7", "running", 2002)]; // of another user
  await page.goto("/storage");
  const start = page.getByRole("button", { name: "Start the check" });
  await expect(page.getByText(/marks lost files and deletes nothing/)).toBeVisible();
  await expect(page.getByRole("link", { name: "Open task" })).toHaveCount(0);
  await start.click();
  await expect(start).toBeDisabled();
  await expect(page.getByText(/^Last check:/)).toBeVisible();
  expect(state.starts).toBe(1);

  state.tasks = [check("9", "running", 1001, progress)];
  await page.getByRole("link", { name: "Open task" }).click();
  await expect(page).toHaveURL(/\/tasks\/9$/);
  const bar = page.getByRole("progressbar", { name: "Check the library" });
  await expect(bar).toHaveAttribute("aria-valuenow", "25");
  await expect(page.getByText(/Channels done: 1 of 3\. Messages listed: 250/)).toBeVisible();
  await expect(page.getByText("No part is missing.")).toHaveCount(0);

  state.tasks = [
    check("9", "completed", 1001, {
      ...progress,
      channelsDone: 3,
      failedChannels: 1,
      lost: 4,
      found: 2,
      brokenFiles: 3,
      completedAt: at(30),
    }),
  ];
  await expect(page.getByText("Missing parts: 4. Files with missing parts: 3.")).toBeVisible();
  await expect(page.getByText("Parts that are there again: 2.")).toBeVisible();
  await expect(page.getByText("Channels that could not be checked completely: 1.")).toBeVisible();
  await expect(bar).toHaveCount(0);
  await page.getByRole("main").getByRole("link", { name: "Open storage" }).click();
  await expect(start).toBeEnabled();
});

test("a check without a loss says so", async ({ page }) => {
  const state = await install(page);
  state.tasks = [
    check("9", "completed", 1001, { ...progress, channelsDone: 3, completedAt: at(30) }),
  ];
  await page.goto("/tasks/9");
  await expect(page.getByText("No part is missing.")).toBeVisible();
});

test("a check that was cancelled does not say that nothing is missing", async ({ page }) => {
  const state = await install(page);
  const stopped = { ...progress, incomplete: true, completedAt: at(30) };
  state.tasks = [check("9", "cancelled", 1001, stopped)];
  await page.goto("/tasks/9");
  await expect(page.getByText(/^The check ended early/)).toBeVisible();
  await expect(page.getByText("No part is missing.")).toHaveCount(0);

  state.tasks = [
    check("9", "cancelled", 1001, { ...stopped, channelsDone: 3, failedChannels: 1, lost: 4 }),
  ];
  await page.reload();
  await expect(page.getByText("Channels that could not be checked completely: 1.")).toBeVisible();
  await expect(page.getByText(/^The check ended early/)).toHaveCount(0);
  await expect(
    page.getByText(/^Files whose loss is confirmed are on the Storage page/),
  ).toBeVisible();
});

test("a second check is refused in words and shows the one that runs", async ({ page }) => {
  const state = await install(page);
  state.refuse = true;
  await page.goto("/storage");
  await page.getByRole("button", { name: "Start the check" }).click();
  await expect(
    page.getByText("A check of your library is already waiting or running."),
  ).toBeVisible();
  await expect(page.getByText("private detail")).toHaveCount(0);
  await expect(page.getByRole("link", { name: "Open task" })).toHaveAttribute("href", "/tasks/8");
});

for (const path of ["/storage", "/settings/channels"]) {
  test(`${path} shows how full each channel is`, async ({ page }) => {
    await install(page, [
      channel(1, "Films", 800, { selected: true }),
      channel(2, "Series", 1200),
      channel(3, "Music", 799),
      channel(4, "Open", 5, { partLimit: 0 }),
    ]);
    await page.goto(path);
    for (const [name, percent, text] of [
      ["Films", "80", "800 of 1,000 parts · 80%"],
      ["Series", "100", "1,200 of 1,000 parts · 100%"],
      ["Music", "79", "799 of 1,000 parts · 79%"],
    ]) {
      const bar = page.getByRole("progressbar", { name: `Fill of ${name}`, exact: true });
      await expect(bar).toHaveAttribute("aria-valuenow", percent);
      await expect(page.getByText(text, { exact: true })).toBeVisible();
    }
    await expect(page.getByText("5 parts, no limit")).toBeVisible();
    await expect(page.getByRole("progressbar", { name: "Fill of Open" })).toHaveCount(0);
    await expect(page.getByText(/^Uploads will stop when it is full\./)).toHaveCount(1);
    expect(
      await page.evaluate(
        () => document.documentElement.scrollWidth - document.documentElement.clientWidth,
      ),
    ).toBe(0);
  });
}

test("a nearly full channel that gets a successor asks for nothing", async ({ page }) => {
  await install(page, [channel(1, "Films", 1000, { selected: true, autoCreate: true })]);
  await page.goto("/settings/channels");
  await expect(page.getByText(/a new channel is created by itself/)).toBeVisible();
  await expect(page.getByText(/Uploads will stop/)).toHaveCount(0);
});
