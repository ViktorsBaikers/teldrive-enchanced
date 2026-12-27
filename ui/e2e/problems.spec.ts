import { readdirSync, readFileSync } from "node:fs";
import { join } from "node:path";
import { expect, type Page, test } from "@playwright/test";
import type { components } from "../src/api/schema";
import { type Failure, failRequest, signIn } from "./fixtures/signed-in";

type Problem = components["schemas"]["Problem"];

const logSince = "2026-07-20T08:00:00Z";
const at = (minute: number) => `2026-07-22T12:${String(minute).padStart(2, "0")}:00Z`;

const problems: Problem[] = [
  {
    id: "a1",
    source: "server",
    severity: "error",
    event: "http.request",
    count: 4,
    firstAt: at(1),
    lastAt: at(9),
    code: "service_unavailable",
    status: 500,
    sqlState: "42P01",
    operation: "uploadPart",
    requestId: "4f6c2f0e-request",
  },
  {
    id: "a2",
    source: "file",
    severity: "error",
    event: "files_lost",
    count: 12,
    firstAt: at(2),
    lastAt: at(8),
    subject: "holiday.mkv",
    fileId: "11111111-1111-4111-8111-111111111111",
  },
  {
    id: "a3",
    source: "task",
    severity: "error",
    event: "task_failed",
    count: 1,
    firstAt: at(7),
    lastAt: at(7),
    kind: "teldrive_provision_bots",
    reason: "rate_limited",
    telegramError: "FLOOD_WAIT",
    jobId: "77",
  },
  {
    id: "a4",
    source: "bot",
    severity: "error",
    event: "bot_off",
    count: 1,
    firstAt: at(6),
    lastAt: at(6),
    subject: "old_bot",
    botId: 555,
    reason: "account_deleted",
    telegramError: "INPUT_USER_DEACTIVATED",
    advice: "remove",
    jobId: "78",
    openJobId: "79",
    nextTryAt: at(40),
  },
  {
    id: "a7",
    source: "bot",
    severity: "error",
    event: "bot_off",
    count: 1,
    firstAt: at(6),
    lastAt: at(6),
    subject: "bot-556",
    botId: 556,
    reason: "token_rejected",
  },
  {
    id: "a8",
    source: "bot",
    severity: "warning",
    event: "bot_failing",
    count: 48,
    firstAt: at(5),
    lastAt: at(6),
    subject: "pool_1",
    botId: 557,
    reason: "owner_account",
    telegramError: "USER_DEACTIVATED",
  },
  {
    id: "a5",
    source: "server",
    severity: "warning",
    event: "telegram.flood_wait",
    count: 1,
    firstAt: at(5),
    lastAt: at(5),
    until: at(30),
    kind: "upload.getFile",
  },
  {
    id: "a6",
    source: "server",
    severity: "error",
    event: "something.new_in_the_server",
    count: 1,
    firstAt: at(4),
    lastAt: at(4),
  },
  {
    id: "a9",
    source: "task",
    severity: "error",
    event: "import_failed",
    count: 1,
    firstAt: at(3),
    lastAt: at(3),
    subject: "gone.mkv",
    kind: "teldrive_upload_batch",
    reason: "not_found",
    jobId: "80",
  },
];

async function install(page: Page, items: Problem[]) {
  const state = {
    list: {
      items,
      total: items.length,
      checkedAt: at(10),
      logSince,
    } as components["schemas"]["ProblemList"],
    failure: undefined as Failure | undefined,
  };
  await signIn(page, (_, route) => route.fulfill({ json: { items: [], total: 0 } }));
  await page.route("**/api/v1/problems", (route) =>
    state.failure ? failRequest(route, state.failure) : route.fulfill({ json: state.list }),
  );
  return state;
}

const openMenu = async (page: Page, isMobile: boolean) => {
  if (isMobile) await page.getByRole("button", { name: /^Open navigation/ }).click();
};

test("problems say what happened, how often, what it concerns and what helps", async ({ page }) => {
  await install(page, problems);
  await page.goto("/problems");
  const rows = page.getByRole("list", { name: "Problems" }).locator(":scope > li");
  await expect(rows).toHaveCount(problems.length);
  const [request, lost, task, bot, token, owner, flood, unknown, source] = problems.map(
    (_, index) => rows.nth(index),
  );

  await expect(request).toContainText("The server could not carry out a request.");
  await expect(request).toContainText("Count: 4");
  await expect(lost).toContainText(
    "Open the Storage page: it names the files and says what to do.",
  );
  await expect(request).toContainText("Request ID: 4f6c2f0e-request");
  await expect(request).toContainText(
    "http.request · uploadPart · service_unavailable · HTTP 500 · SQLSTATE 42P01",
  );
  await expect(lost).toContainText("gone from Telegram or damaged there. Last file: holiday.mkv");
  await expect(lost).toContainText("Count: 12");
  await expect(lost.getByRole("link", { name: "Open storage" })).toHaveAttribute(
    "href",
    "/storage",
  );
  await expect(task).toContainText("Telegram asked the bot to wait.");
  await expect(task.getByRole("link", { name: "Open task" })).toHaveAttribute("href", "/tasks/77");
  await expect(bot).toContainText("Remove this bot: it does not come back.");
  await expect(bot).toContainText("last finished check. The next check starts at");
  await expect(bot.getByRole("link", { name: "78" })).toHaveAttribute("href", "/tasks/78");
  await expect(bot.getByRole("link", { name: "Open bots" })).toHaveAttribute(
    "href",
    "/settings/bots",
  );
  await expect(token).toContainText("Add the bot again with a valid token.");
  await expect(token).not.toContainText("Run this bot alone");
  await expect(owner).toContainText("Telegram refuses your own account, not the bot.");
  await expect(owner.getByRole("link", { name: "Open sessions" })).toHaveAttribute(
    "href",
    "/settings/sessions",
  );
  await expect(flood).toContainText("The server continues by itself after");
  await expect(unknown).toContainText("The server reported a problem.");
  await expect(unknown).toContainText("something.new_in_the_server");
  await expect(unknown).toContainText("Look in the log of the server at the time of this line.");
  await expect(unknown).not.toContainText("continues by itself");
  await expect(source).toContainText("could not be read. Last ones: gone.mkv");
  await expect(source).toContainText("The file does not exist there.");
  await expect(source).toContainText("only this source is read");
  await expect(source.getByRole("link", { name: "Open task" })).toHaveAttribute(
    "href",
    "/tasks/80",
  );
  expect(await page.evaluate(() => document.documentElement.scrollWidth <= window.innerWidth)).toBe(
    true,
  );
});

test("a source that changed asks for a new import and nothing else", async ({ page }) => {
  const changed: Problem = { ...problems[problems.length - 1], id: "c1", reason: "changed" };
  await install(page, [
    changed,
    { ...changed, id: "c2", event: "import_retrying", severity: "warning", until: at(30) },
  ]);
  await page.goto("/problems");
  const rows = page.getByRole("listitem").filter({ hasText: "gone.mkv" });
  await expect(rows).toHaveCount(2);
  for (const row of await rows.all()) {
    await expect(row).toContainText("Start a new import.");
    await expect(row).not.toContainText(/start its task again|You need to do nothing/);
  }
});

test("a failed part of an upload names the file, the answer of Telegram and the next step", async ({
  page,
}) => {
  const part: Problem = {
    ...problems[0],
    id: "b1",
    sqlState: undefined,
    code: "internal_error",
    kind: "telegram_upload_failed",
    subject: "The.Dark.River.S01E02.WEBDL-1080p.mkv",
    uploadId: "22222222-2222-4222-8222-222222222222",
  };
  await install(page, [
    { ...part, telegramError: "FILE_PARTS_INVALID", reason: "upstream" },
    { ...part, id: "b2", reason: "deadline_exceeded" },
    { ...part, id: "b3", reason: "connection_reset", subject: undefined },
    { ...part, id: "b4", reason: "database_busy" },
    { ...part, id: "b5", kind: "receipt_reservation_failed", sqlState: "23505" },
  ]);
  await page.goto("/problems");
  const rows = page.getByRole("list", { name: "Problems" }).locator(":scope > li");
  await expect(rows.nth(0)).toContainText(
    "A part of an upload did not reach Telegram. Last file: The.Dark.River.S01E02.WEBDL-1080p.mkv",
  );
  await expect(rows.nth(0)).toContainText("Telegram answered: FILE_PARTS_INVALID");
  await expect(rows.nth(0)).toContainText("has to send this part again. rclone does so by itself");
  await expect(rows.nth(0).getByRole("link", { name: "Open bots" })).toBeVisible();
  await expect(rows.nth(1)).toContainText("Telegram did not answer in time.");
  await expect(rows.nth(2)).toContainText("The connection to Telegram broke off.");
  await expect(rows.nth(2)).not.toContainText("Last file:");
  await expect(rows.nth(3)).toContainText("The database did not answer in time");
  await expect(rows.nth(4)).toContainText("The server could not carry out a request. Last file:");
  await expect(rows.nth(3)).not.toContainText("reach Telegram");
  await expect(rows.nth(4)).not.toContainText("reach Telegram");
});

test("an upload channel that is gone is named and leads to the channels", async ({ page }) => {
  await install(page, [
    {
      ...problems[0],
      severity: "warning",
      sqlState: undefined,
      code: "channel_unavailable",
      status: 409,
      kind: "telegram_upload_failed",
      telegramError: "CHANNEL_PRIVATE",
      subject: "films",
      channelId: 9001,
      uploadId: "22222222-2222-4222-8222-222222222222",
    },
  ]);
  await page.goto("/problems");
  const row = page.getByRole("list", { name: "Problems" }).locator(":scope > li");
  await expect(row).toContainText(
    "Telegram no longer has the upload channel, or it is closed to your account. Last channel: films",
  );
  await expect(row).toContainText("Create or select another channel.");
  await row.getByRole("link", { name: "Open channels" }).click();
  await expect(page).toHaveURL(/\/settings\/channels$/);
});

test("a lost login names the bot and opens its row", async ({ page }) => {
  const bots = Array.from({ length: 40 }, (_, index) => ({
    id: 500 + index,
    username: `pool_${index}`,
    enabled: true,
    consecutiveFailures: 0,
    failedChannels: 0,
    createdAt: at(0),
  }));
  await install(page, [
    {
      id: "c1",
      source: "server",
      severity: "warning",
      event: "telegram.bot_login_lost",
      count: 3,
      firstAt: at(1),
      lastAt: at(9),
      subject: "pool_33",
      botId: 533,
      telegramError: "AUTH_KEY_DUPLICATED",
    },
    {
      id: "c2",
      source: "server",
      severity: "warning",
      event: "telegram.bot_login_lost",
      count: 1,
      firstAt: at(1),
      lastAt: at(2),
      botId: 9999, // the bot of another user, for an administrator
    },
    {
      id: "c3",
      source: "server",
      severity: "warning",
      event: "telegram.bot_login_lost",
      count: 1,
      firstAt: at(0),
      lastAt: at(1),
      subject: "pool_34",
      botId: 534,
      telegramError: "SESSION_REVOKED",
    },
  ]);
  await page.route("**/api/v1/bots?*", (route) => route.fulfill({ json: { items: bots } }));
  await page.goto("/problems");
  const rows = page.getByRole("list", { name: "Problems" }).locator(":scope > li");
  await expect(rows.nth(0)).toContainText("in use twice at once. Last bot: pool_33");
  await expect(rows.nth(0)).toContainText("only one Teldrive server uses this database");
  await expect(rows.nth(1).getByRole("link")).toHaveCount(0);
  await expect(rows.nth(2)).toContainText("no longer accepted the login of a bot");
  await expect(rows.nth(2)).not.toContainText("twice");
  await rows.nth(0).getByRole("link", { name: "Open bot", exact: true }).click();
  await expect(page).toHaveURL(/\/settings\/bots#bot-533$/);
  await expect(page.locator("#bot-533")).toBeFocused();
  await expect(page.getByRole("button", { name: "Provision bot pool_33" })).toBeInViewport();
});

/** What each name of the server log says on the page. Only a server that really goes on says so. */
const logLines: Record<string, { says: string; helps: string }> = {
  "database_copy.download_failed": {
    says: "download of a copy of the database broke off",
    helps: "start it again",
  },
  "database_copy.not_started": {
    says: "daily copy of the database could not be started",
    helps: "Look in the log",
  },
  "database_copy.old_copies_kept": {
    says: "Older copies of the database could not be removed",
    helps: "may delete files in the folder",
  },
  "database_copy.result_not_recorded": {
    says: "The database did not answer",
    helps: "Look in the log",
  },
  "http.request": { says: "could not carry out a request", helps: "Try it again." },
  "api.request_failed": { says: "could not carry out a request", helps: "Try it again." },
  "api.stream_failed": { says: "transfer broke off", helps: "Try it again." },
  "api.image_write_failed": { says: "transfer broke off", helps: "start it again" },
  "api.event_list_failed": { says: "The database did not answer", helps: "continues by itself" },
  "api.content_damaged": {
    says: "content of a file is damaged in Telegram",
    helps: "Upload the file again",
  },
  "api.content_unavailable": {
    says: "did not find a part of the content of a file",
    helps: "If it plays, leave it.",
  },
  "bots.provision_not_recorded": {
    says: "answered for a bot could not be saved",
    helps: "run that bot alone",
  },
  "channels.allocation_retained": {
    says: "could not finish a new upload channel",
    helps: "The next upload tries again.",
  },
  "channels.bot_provision_not_queued": {
    says: "Bots are missing in a new channel",
    helps: "Run all bots",
  },
  "download.cache_failed": {
    says: "The disk of the download cache cannot be used",
    helps: "Make room on this disk",
  },
  "events.listener_disconnected": {
    says: "The database did not answer",
    helps: "continues by itself",
  },
  "images.decoder_failed": {
    says: "could not make the preview of a picture",
    helps: "you can still open and download it",
  },
  "images.decoder_not_started": {
    says: "Everything else goes on.",
    helps: "Look in the log of the server",
  },
  "jobs.purge_not_queued": {
    says: "could not be cleared away at once",
    helps: "continues by itself",
  },
  "lost_parts.recheck_failed": {
    says: "Telegram did not answer a request as expected.",
    helps: "continues by itself",
  },
  "new_files.channel_not_read": {
    says: "Telegram did not answer a request as expected.",
    helps: "continues by itself",
  },
  "new_files.part_missing": {
    says: "Telegram no longer has a part of a new file.",
    helps: "Teldrive asks again, at the earliest after an hour.",
  },
  "orphan_cleanup.listing_interrupted": {
    says: "Telegram did not answer a request as expected.",
    helps: "continues by itself",
  },
  "orphan_cleanup.signed_out": {
    says: "no longer accepts the login of an account",
    helps: "If it is your account, sign out and sign in again.",
  },
  "telegram.bot_check_inconclusive": { says: "gave no clear result", helps: "continues by itself" },
  "telegram.bot_login_dropped_again": { says: "login of a bot", helps: "continues by itself" },
  "telegram.bot_login_lost": {
    says: "ended the login of a bot, because the same login was in use twice",
    helps: "continues by itself",
  },
  "telegram.default_application_credentials": {
    says: "The server uses the sample application of Telegram, not one of its own.",
    helps: "Create your own application at my.telegram.org",
  },
  "telegram.download_stream_account_dropped": {
    says: "Telegram did not answer a request as expected.",
    helps: "continues by itself",
  },
  "telegram.flood_wait": { says: "makes an account or a bot wait", helps: "continues by itself" },
  "telegram.media_only_failed": {
    says: "Telegram did not answer a request as expected.",
    helps: "continues by itself",
  },
  "telegram.pool_panic": {
    says: "An error in the program of the server",
    helps: "Look in the log of the server",
  },
  "telegram.precise_limit_rejected": {
    says: "Telegram did not answer a request as expected.",
    helps: "continues by itself",
  },
  "telegram.rpc_retry_exhausted": {
    says: "Telegram did not answer a request as expected.",
    helps: "If something broke off at this time, start it again.",
  },
  "telegram.short_answer": {
    says: "Telegram did not answer a request as expected.",
    helps: "continues by itself",
  },
  "upload.lease_renew_failed": {
    says: "The database did not answer",
    helps: "the program that uploads has to send it again",
  },
};

/** Lines that this page never gets, and why. */
const neverShown: Record<string, string> = {
  "database_copy.failed": "the copy has a line of its own",
  "jobs.workers_held": "the restored database has a line of its own",
  "job.failed": "the task has a line of its own",
  "job.panicked": "the task has a line of its own",
  "telegram.bot_disabled": "the bot has a line of its own",
  "orphan_cleanup.channel_not_readable": "the channel has a line of its own",
  "api.lost_content_not_recorded": "api.content_unavailable came before it",
  "channel.created": "nothing is wrong",
  "api.auth_failed": "an answer below 500 is about the request of the client",
  "http.connections_closed": "the server ends",
  "application.stopped": "the server ends",
  "backfill.session_failed": "a command of its own, without this page",
  "backfill.batch_failed": "a command of its own, without this page",
  "backfill.decrypt_size_failed": "a command of its own, without this page",
  "backfill.update_db_failed": "a command of its own, without this page",
};

test("each warning and error of the server log says what is true and what helps", async ({
  page,
}) => {
  const root = join(process.cwd(), "..");
  const logged = ["internal", "cmd"]
    .flatMap((folder) =>
      readdirSync(join(root, folder), { recursive: true, encoding: "utf8" }).map((file) =>
        join(root, folder, file),
      ),
    )
    .filter((file) => file.endsWith(".go") && !file.endsWith("_test.go"))
    .flatMap((file) => readFileSync(file, "utf8").split("\n"))
    .filter((line) => /\b(Warn|Error)(Context)?\(|slog\.Level(Warn|Error)|, level, "/.test(line))
    .flatMap((line) => line.match(/"[a-z0-9_]+(\.[a-z0-9_]+)+"/g) ?? [])
    .map((name) => name.slice(1, -1));
  expect(logged.length).toBeGreaterThan(20);
  expect(logged.filter((name) => !(name in logLines) && !(name in neverShown))).toEqual([]);

  const names = Object.keys(logLines);
  await install(
    page,
    names.map((event, index) => ({
      id: `log${index}`,
      source: "server",
      severity: "warning",
      event,
      count: 1,
      firstAt: at(5),
      lastAt: at(5),
      until: event === "telegram.flood_wait" ? at(30) : undefined,
      botId: event === "telegram.download_stream_account_dropped" ? 555 : undefined,
    })),
  );
  await page.goto("/problems");
  const rows = page.getByRole("list", { name: "Problems" }).locator(":scope > li");
  await expect(rows).toHaveCount(names.length);
  for (const [index, name] of names.entries()) {
    const { says, helps } = logLines[name];
    await expect(rows.nth(index)).toContainText(name);
    await expect(rows.nth(index)).toContainText(says);
    await expect(rows.nth(index)).toContainText(helps);
    if (name === "telegram.download_stream_account_dropped")
      await expect(rows.nth(index)).toContainText("Bot ID: 555");
    if (helps !== "continues by itself")
      await expect(rows.nth(index)).not.toContainText("continues by itself");
  }
});

test("a nearly full upload channel says whether something has to be done", async ({ page }) => {
  await install(
    page,
    ["channel_nearly_full", "channel_nearly_full_auto"].map((event, index) => ({
      id: event,
      source: "channel",
      severity: "warning",
      event,
      count: 1,
      firstAt: at(5),
      lastAt: at(5),
      subject: `Films ${index}`,
      channelId: index + 1,
    })),
  );
  await page.goto("/problems");
  const rows = page.getByRole("list", { name: "Problems" }).locator(":scope > li");
  for (const [index, helps] of [
    "Uploads will stop when it is full. Turn on automatic channel creation or select another channel.",
    "When it is full, a new channel is created by itself. You do not have to do anything.",
  ].entries()) {
    await expect(rows.nth(index)).toContainText(
      `At least 80% of the upload channel is in use: Films ${index}`,
    );
    await expect(rows.nth(index)).toContainText(helps);
    await expect(rows.nth(index).getByRole("link", { name: "Open channels" })).toHaveAttribute(
      "href",
      "/settings/channels",
    );
  }
});

test("the navigation counts new problems until the page was open", async ({ page, isMobile }) => {
  const state = await install(page, problems);
  await page.goto("/shared");
  if (isMobile)
    await expect(
      page.getByRole("button", { name: `Open navigation. New problems: ${problems.length}` }),
    ).toBeVisible();
  await openMenu(page, isMobile);
  await expect(page.getByRole("img", { name: `New problems: ${problems.length}` })).toBeVisible();
  await page.getByRole("link", { name: /^Problems/ }).click();
  await expect(page.getByText("New", { exact: true })).toHaveCount(problems.length);
  await openMenu(page, isMobile);
  await expect(page.getByRole("img", { name: /New problems/ })).toHaveCount(0);

  state.list = {
    ...state.list,
    items: [{ ...problems[0], count: 5, lastAt: at(12) }, ...problems.slice(1)],
    checkedAt: at(13),
  };
  await page.goto("/shared");
  await openMenu(page, isMobile);
  await expect(page.getByRole("img", { name: "New problems: 1" })).toBeVisible();
  await page.getByRole("link", { name: /^Problems/ }).click();
  await expect(page.getByText("New", { exact: true })).toHaveCount(1);
});

test("problems page shows an empty list and a failed load as different things", async ({
  page,
}) => {
  const state = await install(page, []);
  state.failure = 500;
  await page.goto("/problems");
  await expect(page.getByRole("alert")).toContainText("The problems could not be loaded", {
    timeout: 20_000,
  });
  await expect(page.getByText("private detail")).toHaveCount(0);
  state.failure = undefined;
  await page.getByRole("button", { name: "Retry" }).click();
  await expect(page.getByRole("heading", { name: "Nothing went wrong" })).toBeVisible();
  await expect(page.getByText(/keeps the messages of its log in memory only/)).toBeVisible();
});

test("the copy of the database has its own lines", async ({ page }) => {
  const line = (id: string, event: string, extra: Partial<Problem> = {}): Problem => ({
    id,
    source: "copy",
    severity: "error",
    event,
    count: 1,
    firstAt: at(5),
    lastAt: at(5),
    ...extra,
  });
  await install(page, [
    line("c1", "copy_failed", { reason: "login_refused" }),
    line("c2", "copy_overdue"),
    line("c3", "workers_held", { severity: "warning" }),
  ]);
  await page.goto("/problems");
  const rows = page.getByRole("list", { name: "Problems" }).getByRole("listitem");
  await expect(rows.nth(0)).toContainText("The last copy of the database failed.");
  await expect(rows.nth(0)).toContainText("Add the key to ~/.ssh/authorized_keys");
  await expect(rows.nth(1)).toContainText("for more than 48 hours");
  await expect(rows.nth(2)).toContainText("teldrive resume-workers");
  for (const index of [0, 1, 2])
    await expect(rows.nth(index).getByRole("link", { name: "Open database copy" })).toHaveAttribute(
      "href",
      "/settings/database-copy",
    );
});
