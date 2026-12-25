import { expect, type Page, test } from "@playwright/test";
import type { BotChannel, BotSummary } from "../src/api/types";
import { type Failure, failRequest, signIn } from "./fixtures/signed-in";

const createdAt = "2026-07-22T12:00:00Z";
const reasons: { reason: NonNullable<BotSummary["lastFailureReason"]>; text: string }[] = [
  { reason: "token_rejected", text: "Telegram does not accept the token." },
  { reason: "too_many_admins", text: "limit for admins or bots" },
  { reason: "admin_rights_missing", text: "Admin rights are missing" },
  { reason: "admin_change_too_early", text: "new sign-in change admins" },
  { reason: "channel_unavailable", text: "private, deleted or not known" },
  { reason: "signed_out", text: "sign-in is no longer valid" },
  { reason: "connection_failed", text: "Telegram could not be reached." },
  { reason: "account_deleted", text: "account was deleted or banned" },
  { reason: "groups_blocked", text: "keeps the bot out of channels" },
  { reason: "removed_from_channel", text: "was removed from a channel" },
  { reason: "too_many_channels", text: "in too many channels" },
  { reason: "other", text: "An unexpected error occurred." },
];
const last = reasons.length - 1;

/** 40 working bots and 12 stopped ones, each with another reason. */
function pool(): BotSummary[] {
  return [
    ...reasons.map(({ reason }, index) => ({
      id: 8001 + index,
      username: `stopped_${reason}`,
      enabled: false,
      createdAt,
      consecutiveFailures: index + 1,
      lastFailureReason: reason,
      offReason: "switched_off" as const,
      failedChannels: 0,
    })),
    ...Array.from({ length: 40 }, (_, index) => ({
      id: 7001 + index,
      username: `pool_${index + 1}`,
      enabled: true,
      createdAt,
      consecutiveFailures: 0,
      failedChannels: 0,
      lastUsedAt: createdAt,
    })),
  ];
}

async function installBots(page: Page) {
  const state = {
    bots: pool(),
    failure: undefined as Failure | undefined,
    provisions: [] as string[],
    job: { status: "running", attempt: 1, scheduledAt: createdAt },
    channels: [] as BotChannel[],
    channelRequests: 0,
    repeatedCursor: undefined as string | undefined,
  };
  await signIn(page, (request, route, url) => {
    if (state.failure) return failRequest(route, state.failure);
    if (request === "GET /v1/bots") {
      const start = Number(url.searchParams.get("cursor") ?? 0);
      const end = start + Number(url.searchParams.get("limit"));
      const nextCursor = state.repeatedCursor ?? (end < state.bots.length ? `${end}` : undefined);
      return route.fulfill({ json: { items: state.bots.slice(start, end), nextCursor } });
    }
    if (/^GET \/v1\/bots\/\d+\/channels$/.test(request)) {
      state.channelRequests++;
      return route.fulfill({ json: { items: state.channels } });
    }
    if (request === "POST /v1/bots/provision") {
      state.provisions.push(request);
      return route.fulfill({ status: 202, json: { jobIds: state.bots.map(({ id }) => `${id}`) } });
    }
    if (request.endsWith("/provision")) {
      state.provisions.push(request);
      return route.fulfill({ status: 202, json: { jobId: "5" } });
    }
    if (request === "GET /v1/jobs/5") return route.fulfill({ json: { id: "5", ...state.job } });
    if (request.startsWith("DELETE /v1/bots/")) {
      state.failure = 503;
      return route.fulfill({ status: 204 });
    }
    return route.fulfill({ status: 404, json: {} });
  });
  return state;
}

test("each stopped bot shows its reason, and Retry queues only that bot", async ({ page }) => {
  const state = await installBots(page);
  await page.goto("/settings/bots");
  await expect(page.getByText("40 work, 12 stopped", { exact: true })).toBeVisible();
  for (const { text } of reasons) await expect(page.getByText(text)).toHaveCount(1);
  await expect(page.getByText("Failures since the last success: 12")).toBeVisible();
  await expect(page.getByText(/^Last successful upload/)).toHaveCount(40);
  await expect(page.getByRole("button", { name: /^Retry bot/ })).toHaveCount(12);
  await expect(page.getByRole("button", { name: /^Provision bot/ })).toHaveCount(40);

  const retry = page.getByRole("button", { name: "Retry bot stopped_too_many_admins" });
  await retry.focus();
  await page.keyboard.press("Enter");
  await expect(page.getByText("Bot provisioning queued", { exact: true })).toBeVisible();
  await expect(retry).toBeFocused();
  await expect(retry).toHaveAttribute("data-pending");
  await page.keyboard.press("Enter");
  expect(state.provisions).toEqual(["POST /v1/bots/8002/provision"]);
  expect(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth)).toBe(true);
});

test("stopped bots and bots with a problem come first, also from a later page", async ({
  page,
}) => {
  const state = await installBots(page);
  const [stopped, ...rest] = state.bots;
  const working = rest.slice(last).concat(
    Array.from({ length: 208 }, (_, index) => ({
      ...rest[last],
      id: 9001 + index,
      username: `more_${index + 1}`,
    })),
  );
  state.bots = [...working, stopped]; // 249: the stopped one is on the second page
  state.bots[30] = { ...state.bots[30], failedChannels: 2 };
  state.bots[240] = { ...state.bots[240], lastFailureReason: "rate_limited" };
  await page.goto("/settings/bots");
  await expect(page.getByText("248 work, 1 stopped", { exact: true })).toBeVisible();
  const order = () =>
    page
      .getByRole("button", { name: /^(Provision|Retry) bot / })
      .evaluateAll((buttons) => buttons.map((button) => button.getAttribute("aria-label")));
  const first = [
    "Retry bot stopped_token_rejected",
    "Provision bot pool_31",
    "Provision bot more_201",
    "Provision bot pool_1",
    "Provision bot pool_2",
  ];
  expect((await order()).slice(0, 5)).toEqual(first);

  // The repaired bot stays where the owner looks at it; the next visit sorts again.
  state.job = { status: "completed", attempt: 1, scheduledAt: createdAt };
  Object.assign(stopped, { enabled: true, lastFailureReason: undefined, consecutiveFailures: 0 });
  await page.getByRole("button", { name: first[0] }).click();
  await expect(page.getByText("249 work, 0 stopped", { exact: true })).toBeVisible();
  expect((await order())[0]).toBe("Provision bot stopped_token_rejected");
  await page.reload();
  await expect(page.getByText("249 work, 0 stopped", { exact: true })).toBeVisible();
  expect((await order()).slice(0, 3)).toEqual([first[1], first[2], first[3]]);
});

test("the list ends when the server repeats a cursor", async ({ page }) => {
  const state = await installBots(page);
  state.repeatedCursor = "200";
  await page.goto("/settings/bots");
  await expect(page.getByText("40 work, 12 stopped", { exact: true })).toBeVisible();
});

test("Retry shows how the check goes and how it ends", async ({ page }) => {
  const state = await installBots(page);
  await page.goto("/settings/bots");
  const retry = page.getByRole("button", { name: "Retry bot stopped_other" });
  const result = page.getByRole("status").filter({ hasText: /./ });
  await retry.click();
  await expect(result).toHaveText("The bot is being checked…");
  state.job = {
    status: "retryable",
    attempt: 1,
    scheduledAt: new Date(Date.now() + 60_000).toISOString(),
  };
  state.bots[last].lastFailureReason = "connection_failed";
  await expect(result).toContainText("Not done yet. Next try:", { timeout: 10_000 });
  await expect(retry).toHaveAttribute("data-pending");
  await expect(page.getByText("Telegram could not be reached.")).toHaveCount(2);

  state.job = { status: "discarded", attempt: 3, scheduledAt: createdAt };
  state.bots[last].lastFailureReason = "signed_out";
  await expect(result).toHaveText("The check failed.", { timeout: 10_000 });
  await expect(page.getByText("sign-in is no longer valid")).toHaveCount(2);
  await expect(retry).not.toHaveAttribute("data-pending");

  state.job = { status: "completed", attempt: 1, scheduledAt: createdAt };
  Object.assign(state.bots[last], {
    enabled: true,
    lastFailureReason: undefined,
    consecutiveFailures: 0,
  });
  await retry.click();
  await expect(result).toHaveText("Done. The bot works again.", { timeout: 10_000 });
  await expect(page.getByText("41 work, 11 stopped", { exact: true })).toBeVisible();
  await expect(retry).toHaveCount(0);
  expect(state.provisions).toHaveLength(2);
});

test("a bot that waits shows until when, and an old wait is not shown", async ({ page }) => {
  const state = await installBots(page);
  Object.assign(state.bots[last + 1], {
    consecutiveFailures: 2,
    lastFailureReason: "rate_limited",
    retryAfter: new Date(Date.now() + 3_600_000).toISOString(),
  });
  Object.assign(state.bots[last + 2], {
    retryAfter: createdAt,
    lastFailureReason: "connection_failed",
  });
  await page.goto("/settings/bots");
  await expect(page.getByText("39 work, 1 waiting, 12 stopped", { exact: true })).toBeVisible();
  await expect(page.getByText(/^Waiting until/)).toHaveCount(1);
  await expect(page.getByText("Telegram asked the bot to wait.")).toBeVisible();
  // Both take transfers again without help.
  await expect(page.getByRole("button", { name: /^Retry bot pool/ })).toHaveCount(0);
});

for (const failure of [500, 503, "no connection"] as Failure[]) {
  test(`a bot list that fails with ${failure} is not called empty`, async ({ page }) => {
    const state = await installBots(page);
    state.failure = failure;
    await page.goto("/settings/bots");
    const alert = page.getByRole("alert");
    await expect(alert).toContainText("This page could not be shown", { timeout: 15_000 });
    await expect(page.getByText("No Telegram bots")).toHaveCount(0);
    state.failure = undefined;
    await alert.getByRole("button", { name: "Retry" }).click();
    await expect(page.getByText("40 work, 12 stopped", { exact: true })).toBeVisible();
  });
}

test("a failed refresh keeps the bots and shows a hint", async ({ page }) => {
  const state = await installBots(page);
  await page.goto("/settings/bots");
  await expect(page.getByText("40 work, 12 stopped", { exact: true })).toBeVisible();
  await page.getByRole("button", { name: "Delete bot pool_1", exact: true }).click();
  await page.getByRole("alertdialog").getByRole("button", { name: "Delete bot" }).click();
  const hint = page.getByRole("status").filter({ hasText: "last loaded state" });
  await expect(hint).toBeVisible({ timeout: 15_000 });
  await expect(page.getByText("40 work, 12 stopped", { exact: true })).toBeVisible();
  state.failure = undefined;
  await hint.getByRole("button", { name: "Retry" }).click();
  await expect(hint).toHaveCount(0);
});

test("a working bot can be run alone and says how it ended", async ({ page }) => {
  const state = await installBots(page);
  await page.goto("/settings/bots");
  const run = page.getByRole("button", { name: "Provision bot pool_1", exact: true });
  await run.click();
  await expect(run).toHaveAttribute("data-pending");
  state.job = { status: "completed", attempt: 1, scheduledAt: createdAt };
  await expect(
    page.getByText("Done. The bot is an administrator in every channel.", { exact: true }),
  ).toBeVisible({ timeout: 10_000 });
  expect(state.provisions).toEqual(["POST /v1/bots/7001/provision"]);

  // The run also ends well when a channel is gone.
  state.bots[last + 2].failedChannels = 1;
  await page.getByRole("button", { name: "Provision bot pool_2", exact: true }).click();
  await expect(
    page.getByRole("status").filter({ hasText: "Channels with a problem: 1" }),
  ).toBeVisible({ timeout: 10_000 });
});

test("each bot shows its channels, the code of Telegram and only a proven advice", async ({
  page,
}) => {
  const state = await installBots(page);
  const adviceUntil = new Date(Date.now() + 3_600_000).toISOString();
  const [token, , , , , , , deleted, groups, , , other] = state.bots;
  Object.assign(token, { telegramError: "ACCESS_TOKEN_EXPIRED", advice: "new_token" });
  Object.assign(deleted, { telegramError: "USER_DEACTIVATED", advice: "remove" });
  Object.assign(groups, { telegramError: "BOT_GROUPS_BLOCKED", advice: "allow_groups" });
  Object.assign(other, { offReason: "not_set_up" });
  Object.assign(state.bots[last + 1], { advice: "wait", adviceUntil, failedChannels: 4 });
  Object.assign(state.bots[last + 2], { advice: "wait", lastTriedAt: createdAt });
  const channel = (channelId: number, rest: Omit<BotChannel, "channelId" | "channelName">) => ({
    channelId,
    channelName: `Storage ${channelId}`,
    ...rest,
  });
  state.channels = [
    channel(1, { state: "administrator", checkedAt: createdAt }),
    channel(2, {
      state: "refused",
      reason: "too_many_admins",
      telegramError: "ADMINS_TOO_MUCH",
      checkedAt: createdAt,
    }),
    channel(3, {
      state: "not_member",
      reason: "removed_from_channel",
      telegramError: "USER_KICKED",
    }),
    channel(4, { state: "failed", reason: "connection_failed" }),
    channel(5, { state: "untried" }),
  ];
  await page.goto("/settings/bots");
  await expect(page.getByText("ACCESS_TOKEN_EXPIRED", { exact: true })).toBeVisible();
  await expect(page.getByText(/^Renew the token/)).toHaveCount(1);
  await expect(page.getByText(/^Remove this bot/)).toHaveCount(1);
  await expect(page.getByText(/^Allow the bot in channels/)).toHaveCount(1);
  await expect(page.getByText(/^Try again later: Telegram accepts no request before/)).toHaveCount(
    1,
  );
  await expect(page.getByText(/^Try again later: Telegram lets a new sign-in/)).toHaveCount(1);
  await expect(page.getByText("Switched off by the server.")).toHaveCount(last);
  await expect(page.getByText(/^Not in use yet/)).toHaveCount(1);
  await expect(page.getByText(/^Last try/)).toHaveCount(1);
  await expect(page.getByText("Channels with a problem: 4")).toBeVisible();
  expect(state.channelRequests).toBe(0);

  const toggle = page.getByRole("button", { name: "Channels of bot pool_1", exact: true });
  await toggle.focus();
  await page.keyboard.press("Enter");
  await expect(toggle).toHaveAttribute("aria-expanded", "true");
  const rows = page.getByRole("list", { name: "Channels of bot pool_1" }).getByRole("listitem");
  for (const [index, text] of [
    "Administrator",
    "ADMINS_TOO_MUCH",
    "Not a member",
    "No answer",
    "Not tried yet",
  ].entries())
    await expect(rows.nth(index)).toContainText(text);
  expect(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth)).toBe(true);
  await page.keyboard.press("Enter");
  await expect(rows).toHaveCount(0);
  expect(state.channelRequests).toBe(1);
});

test("an unknown reason names its code or its task, and a new run marks the old answer", async ({
  page,
}) => {
  const state = await installBots(page);
  const bot = state.bots[last];
  Object.assign(bot, { failedJobId: "71", advice: "try_again" });
  Object.assign(state.bots[0], {
    lastFailureReason: "other",
    telegramError: "INTERNAL",
    failedJobId: "72",
    advice: "check_channels",
  });
  Object.assign(state.bots[1], {
    lastFailureReason: "database_failed",
    failedJobId: "73",
    openJobId: "74",
    nextTryAt: new Date(Date.now() + 3_600_000).toISOString(),
  });
  await page.goto("/settings/bots");
  await expect(page.getByRole("link", { name: /^Task ID/ })).toHaveCount(1);
  await expect(page.getByRole("link", { name: "Task ID: 71" })).toHaveAttribute(
    "href",
    "/tasks/71",
  );
  await expect(page.getByText("INTERNAL", { exact: true })).toBeVisible();
  await expect(page.getByText(/^Look at the channels of this bot/)).toHaveCount(1);
  await expect(page.getByText("Try again: run this bot once more.")).toHaveCount(1);
  await expect(page.getByText("The database of the server did not answer.")).toBeVisible();
  await expect(page.getByText(/last finished check\. The next check starts at/)).toHaveCount(1);

  // The old answer stays and is marked while the new run goes on.
  bot.openJobId = "5";
  await page.getByRole("button", { name: "Retry bot stopped_other" }).click();
  await expect(page.getByText(/A new check is not finished yet/)).toHaveCount(1);
  await expect(page.getByRole("link", { name: "Task ID: 71" })).toBeVisible();
  Object.assign(bot, {
    enabled: true,
    lastFailureReason: undefined,
    advice: undefined,
    openJobId: undefined,
  });
  state.job = { status: "completed", attempt: 1, scheduledAt: createdAt };
  await expect(page.getByText(/A new check is not finished yet/)).toHaveCount(0, {
    timeout: 10_000,
  });
  await expect(page.getByText("Try again: run this bot once more.")).toHaveCount(0);
  expect(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth)).toBe(true);
});

test("the run of all bots shows its progress without a reload", async ({ page }) => {
  const state = await installBots(page);
  await page.goto("/settings/bots");
  await page.getByRole("button", { name: "Provision all bots" }).click();
  await page.getByRole("alertdialog").getByRole("button").last().click();
  const progress = page.getByText(/of 52 bots checked/);
  await expect(progress).toHaveText("0 of 52 bots checked");
  for (const bot of state.bots.slice(0, 30)) bot.lastTriedAt = new Date().toISOString();
  await expect(progress).toHaveText("30 of 52 bots checked", { timeout: 15_000 });
});
