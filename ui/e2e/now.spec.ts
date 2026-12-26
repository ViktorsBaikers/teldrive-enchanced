import { expect, type Page, test } from "@playwright/test";
import { APP_LOCALES, STRINGS } from "../src/lib/locales";
import { type Failure, failRequest, signIn } from "./fixtures/signed-in";

const GB = 1024 ** 3;
const start = Date.UTC(2026, 11, 26, 12);
const ago = (seconds: number) => new Date(start - seconds * 1000).toISOString();
const uuid = (n: number) => `00000000-0000-4000-8000-${String(n).padStart(12, "0")}`;

const stream = (n: number, extra = {}) => ({
  fileId: uuid(n),
  name: `Film ${n}.mkv`,
  parentId: uuid(900),
  parentPath: "/Movies/Drama",
  size: 40 * GB,
  position: 10 * GB,
  bytesPerSecond: 12 * 1024 ** 2,
  startedAt: ago(320),
  program: "rclone/v1.0.3",
  ...extra,
});

const upload = (n: number, extra = {}) => ({
  uploadId: uuid(n),
  name: `Upload ${n}.mkv`,
  parentPath: "/",
  storedBytes: 2 * GB,
  size: 8 * GB,
  startedAt: ago(90),
  active: true,
  ...extra,
});

const waiting = (n: number, extra = {}) => ({
  path: `Series/Season 1/Episode ${n}.mkv`,
  size: 3 * GB,
  dueInSeconds: 3700,
  tries: 0,
  uploading: false,
  ...extra,
});

type Waiting = ReturnType<typeof waiting>;

const client = (files: Waiting[], status = {}, extra = {}) => ({
  id: "0a".repeat(16),
  reportedAt: ago(5),
  silent: false,
  ...extra,
  status: {
    program: "rclone v1.0.3",
    host: "homeserver",
    cacheTotalBytes: 1000 * GB,
    cacheFreeBytes: 400 * GB,
    cacheUsedBytes: 80 * GB,
    waitingFiles: files.length,
    waitingBytes: files.reduce((sum, file) => sum + file.size, 0),
    files,
    ...status,
  },
});

const channel = {
  id: 7,
  name: "Films",
  fill: { usedParts: 420_000, partLimit: 500_000, autoCreate: true },
};

const answer = (extra = {}) => ({
  at: ago(0),
  streams: [] as ReturnType<typeof stream>[],
  uploads: [] as ReturnType<typeof upload>[],
  uploadsTotal: 0,
  clients: [client([])],
  bots: { working: 50, waiting: 2, disabled: 3 },
  channel: channel as object | undefined,
  ...extra,
});

async function install(page: Page, now: object, locale?: string) {
  const state = {
    now,
    requests: 0,
    failure: undefined as Failure | undefined,
    problems: [] as object[],
  };
  await signIn(
    page,
    (request, route) => {
      if (request !== "GET /v1/now") return route.fulfill({ status: 404, json: {} });
      state.requests++;
      return state.failure ? failRequest(route, state.failure) : route.fulfill({ json: state.now });
    },
    locale ? { appearance: { locale } } : {},
  );
  return state;
}

const noSidewaysScroll = async (page: Page) =>
  expect(
    await page.evaluate(
      () => document.documentElement.scrollWidth - document.documentElement.clientWidth,
    ),
  ).toBe(0);

test("reads, uploads and waiting files are told with their place and state", async ({ page }) => {
  await install(
    page,
    answer({
      streams: [
        stream(1),
        stream(1, { position: 20 * GB, startedAt: ago(20), waitingSince: ago(4) }),
        stream(2, { program: "Chrome 140", waitingSince: ago(27), bytesPerSecond: 0 }),
        stream(3, { parentPath: undefined, program: undefined }),
      ],
      uploads: [
        upload(1),
        upload(2, { active: false, size: undefined, startedAt: ago(7300), idleSince: ago(3700) }),
        upload(3, { active: false, idleSince: ago(20) }),
      ],
      uploadsTotal: 3,
      clients: [
        client([
          waiting(1, { uploading: true }),
          waiting(2, { tries: 3 }),
          waiting(3, { held: "the file on the server is newer" }),
          waiting(4, { path: "root.mkv", dueInSeconds: 3 }),
        ]),
      ],
    }),
  );
  await page.goto("/now");
  await expect(page.getByRole("heading", { name: "Now", level: 1 })).toBeVisible();

  const reads = page.getByRole("list", { name: "Being read" }).getByRole("listitem");
  await expect(reads).toHaveCount(3);
  await expect(reads.nth(0)).toContainText("connections: 2");
  await expect(reads.nth(0)).toContainText("24.0 MB/s");
  await expect(reads.nth(0)).toContainText("for 5 min");
  await expect(reads.nth(0)).not.toContainText("Waiting for Telegram");
  await expect(
    reads.nth(0).getByRole("progressbar", { name: "Position in Film 1.mkv" }),
  ).toHaveAttribute("aria-valuetext", "20.0 GB of 40.0 GB");
  await expect(reads.nth(1)).toContainText("Waiting for Telegram for 27 sec");
  await expect(reads.nth(1)).toContainText("Chrome 140");
  await expect(reads.nth(2).getByRole("link")).toHaveCount(0);

  const uploads = page.getByRole("list", { name: "Being uploaded" }).getByRole("listitem");
  await expect(uploads.nth(0)).toContainText("Sending a part");
  await expect(uploads.nth(0).getByRole("progressbar")).toHaveAttribute("aria-valuenow", "25");
  await expect(uploads.nth(1)).toContainText("for 2 hr 1 min");
  await expect(uploads.nth(1)).toContainText("2.0 GB stored, size not known");
  await expect(uploads.nth(1)).toContainText("Waits for the next part");
  await expect(uploads.nth(1)).toContainText("nothing received for 1 hr 1 min");
  await expect(uploads.nth(2)).not.toContainText("nothing received");

  const files = page.getByRole("list", { name: "Waiting in rclone homeserver" });
  await expect(page.getByText("homeserver · rclone v1.0.3")).toBeVisible();
  await expect(files.getByRole("listitem").nth(0)).toContainText("Uploading");
  await expect(files.getByRole("listitem").nth(1)).toContainText("Upload in 1 hr 1 min");
  await expect(files.getByRole("listitem").nth(1)).toContainText("tries: 3");
  await expect(files.getByRole("listitem").nth(2)).toContainText(
    "rclone does not upload this file: the file on the server is newer",
  );
  await expect(files.getByRole("listitem").nth(2)).not.toContainText("Upload in");
  await expect(files.getByRole("listitem").nth(3)).toContainText("Upload is due");
  await noSidewaysScroll(page);

  const link = files.getByRole("link", { name: "Episode 2.mkv" });
  await link.focus();
  await expect(link).toBeFocused();
  await page.keyboard.press("Enter");
  await expect(page).toHaveURL(/\/files\?.*path=%2FSeries%2FSeason\+1/);
});

test("the known reasons of a held file come with the next step", async ({ page }) => {
  const reasons = [
    "upload conflicts with a committed result",
    "vfs cache: rclone or the machine stopped before this file was written in full",
  ];
  const doubled: string[] = [];
  page.on("console", (message) => {
    if (message.text().includes("same key")) doubled.push(message.text());
  });
  await install(
    page,
    answer({
      clients: [
        client([
          ...reasons.flatMap((held, n) => [
            waiting(n, { held }),
            waiting(n, { held: `vfs cache: upload is held: ${held}` }),
          ]),
          waiting(0),
        ]),
      ],
    }),
    "de",
  );
  await page.goto("/now");
  await expect(page.getByText(STRINGS.de["now.heldConflict"])).toHaveCount(2);
  await expect(page.getByText(STRINGS.de["now.heldCutOff"])).toHaveCount(2);
  await expect(page.getByText(/vfs cache|committed result/)).toHaveCount(0);
  expect(doubled).toEqual([]);
});

test("without any work the page says so and still shows the disk, bots and channel", async ({
  page,
}) => {
  await install(page, answer());
  await page.goto("/now");
  await expect(page.getByRole("heading", { name: "Nothing is going on" })).toBeVisible();
  await expect(page.getByText("Nothing waits for its upload.")).toBeVisible();
  await expect(page.getByText("400.0 GB free of 1,000.0 GB")).toBeVisible();
  await expect(page.getByText(/nearly full/)).toHaveCount(0);
  for (const [name, count] of [
    ["Working", "50"],
    ["Have to wait", "2"],
    ["Off", "3"],
  ])
    await expect(
      page.locator("dl > div").filter({ has: page.getByText(name, { exact: true }) }),
    ).toContainText(count);
  await expect(page.getByRole("progressbar", { name: "Fill of Films" })).toHaveAttribute(
    "aria-valuenow",
    "84",
  );
  await noSidewaysScroll(page);
});

test("an rclone that does not report is not taken for an empty queue", async ({ page }) => {
  await install(page, answer({ clients: [], channel: { id: 7, name: "Films" } }));
  await page.goto("/now");
  await expect(page.getByText("This rclone does not report")).toBeVisible();
  await expect(page.getByText(/rclone-enchanced 1\.0\.3 or newer/)).toBeVisible();
  await expect(page.getByText("Nothing waits for its upload.")).toHaveCount(0);
  await expect(page.getByText("The parts of the channel are being counted.")).toBeVisible();
});

test("a silent rclone is shown with its age and without a time of upload", async ({ page }) => {
  await install(
    page,
    answer({
      clients: [
        client([waiting(1)], { cacheFreeBytes: GB }, { silent: true, reportedAt: ago(600) }),
      ],
      channel: undefined,
    }),
  );
  await page.goto("/now");
  await expect(page.getByText(/^No report for 10 min\./)).toBeVisible();
  await expect(page.getByText("Episode 1.mkv")).toBeVisible();
  await expect(page.getByText(/^Upload in/)).toHaveCount(0);
  await expect(page.getByText(/nearly full/)).toHaveCount(0);
  await expect(page.getByText("No channel is selected for uploads.")).toBeVisible();
});

for (const [total, free, low] of [
  [1000, 101, false],
  [1000, 99, true],
  [400, 49, true],
  [400, 51, false],
  [1000, 0, true],
] as const) {
  test(`${free} GB free of ${total} GB ${low ? "is" : "is not"} a warning`, async ({ page }) => {
    const disk = { cacheTotalBytes: total * GB, cacheFreeBytes: free * GB };
    await install(page, answer({ clients: [client([], disk)] }));
    await page.goto("/now");
    await expect(page.getByRole("progressbar", { name: /cache disk on homeserver/ })).toBeVisible();
    await expect(
      page.getByText(/^The disk with the rclone cache on homeserver is nearly full/),
    ).toHaveCount(low ? 1 : 0);
  });
}

test("an unknown disk is neither full nor empty", async ({ page }) => {
  await install(page, answer({ clients: [client([], { cacheTotalBytes: 0, cacheFreeBytes: 0 })] }));
  await page.goto("/now");
  await expect(page.getByText("The free space of the cache disk is not known.")).toBeVisible();
  await expect(page.getByText(/nearly full/)).toHaveCount(0);
  await expect(page.getByRole("progressbar", { name: /cache disk/ })).toHaveCount(0);
});

test("a long list shows 20 files first and the rest on request, also after a refresh", async ({
  page,
}) => {
  const state = await install(
    page,
    answer({
      clients: [
        client(
          Array.from({ length: 45 }, (_, n) => waiting(n + 1)),
          { waitingFiles: 700 },
        ),
      ],
    }),
  );
  await page.goto("/now");
  const rows = page.getByRole("list", { name: /^Waiting in rclone/ }).getByRole("listitem");
  await expect(rows).toHaveCount(20);
  await expect(page.getByText("Not listed here: 655")).toBeVisible();
  const more = page.getByRole("button", { name: "Show all 45" });
  await expect(more).toHaveAttribute("aria-expanded", "false");
  await more.focus();
  await page.keyboard.press("Enter");
  await expect(rows).toHaveCount(45);
  const before = state.requests;
  await expect.poll(() => state.requests, { timeout: 15_000 }).toBeGreaterThan(before);
  await expect(rows).toHaveCount(45);
  const fewer = page.getByRole("button", { name: "Show fewer" });
  await expect(fewer).toBeFocused();
  await fewer.click();
  await expect(rows).toHaveCount(20);
});

test("the page refreshes every 5 seconds while it is visible and not while it is hidden", async ({
  page,
}) => {
  await page.clock.install({ time: start });
  const state = await install(page, answer());
  const show = (visibility: string) =>
    page.evaluate((value) => {
      Object.defineProperty(document, "visibilityState", { configurable: true, value });
      document.dispatchEvent(new Event("visibilitychange", { bubbles: true }));
    }, visibility);
  await page.goto("/now");
  await expect(page.getByRole("heading", { name: "Nothing is going on" })).toBeVisible();
  const first = state.requests;
  state.now = answer({ streams: [stream(1)] });
  await page.clock.runFor(5_100);
  await expect(page.getByText("Film 1.mkv")).toBeVisible();
  expect(state.requests).toBe(first + 1);

  await show("hidden");
  await page.clock.runFor(60_000);
  expect(state.requests).toBe(first + 1);
  state.now = answer({ streams: [stream(2)] });
  await show("visible");
  await expect(page.getByText("Film 2.mkv")).toBeVisible();
});

test("a load that takes long, fails and works again", async ({ page }) => {
  const state = await install(page, answer({ streams: [stream(1)] }));
  let release = () => {};
  const held = new Promise<void>((resolve) => {
    release = resolve;
  });
  await page.route("**/api/v1/now", async (route) => {
    await held;
    await route.fallback();
  });
  await page.goto("/now");
  await expect(page.locator("main [data-slot=spinner]")).toBeVisible();
  await expect(page.getByText("Nothing is going on")).toHaveCount(0);
  state.failure = 500;
  release();
  await expect(page.getByRole("alert")).toContainText("What goes on could not be loaded", {
    timeout: 15_000,
  });
  await expect(page.getByText("private detail")).toHaveCount(0);
  state.failure = undefined;
  await page.getByRole("button", { name: "Retry" }).click();
  await expect(page.getByText("Film 1.mkv")).toBeVisible();

  state.failure = 500;
  await expect(page.getByRole("main").getByRole("status")).toBeVisible({ timeout: 20_000 });
  await expect(page.getByText("Film 1.mkv")).toBeVisible();
});

test("the navigation has the page right after Files", async ({ page }, info) => {
  await install(page, answer());
  await page.goto("/now");
  if (info.project.name === "mobile")
    await page.getByRole("button", { name: "Open navigation" }).click();
  const links = page.getByRole("navigation").getByRole("link");
  await expect(links.nth(0)).toHaveText("Files");
  await expect(links.nth(1)).toHaveText("Now");
  await expect(links.nth(1)).toHaveAttribute("href", "/now");
});

for (const { code } of APP_LOCALES) {
  test(`the page speaks ${code} and fits the screen`, async ({ page }) => {
    await install(
      page,
      answer({
        streams: [stream(1, { waitingSince: ago(90) })],
        uploads: [upload(1)],
        uploadsTotal: 1,
        clients: [
          client([waiting(1), waiting(2, { held: "x" })], { cacheFreeBytes: GB }),
          client([], {}, { id: "0b".repeat(16), silent: true, reportedAt: ago(100_000) }),
        ],
      }),
      code,
    );
    await page.goto("/now");
    await expect(page.getByRole("heading", { level: 1 })).toHaveText(STRINGS[code]["nav.now"]);
    await expect(page.getByText(STRINGS[code]["now.held"], { exact: true })).toBeVisible();
    await noSidewaysScroll(page);
  });
}

test("the problems page leads from a nearly full cache disk to this page", async ({ page }) => {
  await install(page, answer());
  await page.route("**/api/v1/problems*", (route) =>
    route.fulfill({
      json: {
        items: [
          {
            id: "1",
            source: "client",
            severity: "warning",
            event: "cache_disk_low",
            count: 1,
            firstAt: ago(60),
            lastAt: ago(60),
            subject: "homeserver",
          },
        ],
        total: 1,
        checkedAt: ago(0),
        logSince: ago(9000),
      },
    }),
  );
  await page.goto("/problems");
  await expect(
    page.getByText("The disk with the rclone cache is nearly full: homeserver"),
  ).toBeVisible();
  await page.getByRole("main").getByRole("link", { name: "Open Now" }).click();
  await expect(page).toHaveURL(/\/now$/);
});
