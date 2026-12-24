import { expect, type Page, test } from "@playwright/test";
import type { BotSummary } from "../src/api/types";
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
  { reason: "other", text: "An unexpected error occurred." },
];

/** 40 working bots and 8 stopped ones, each with another reason. */
function pool(): BotSummary[] {
  return [
    ...reasons.map(({ reason }, index) => ({
      id: 8001 + index,
      username: `stopped_${reason}`,
      enabled: false,
      createdAt,
      consecutiveFailures: index + 1,
      lastFailureReason: reason,
    })),
    ...Array.from({ length: 40 }, (_, index) => ({
      id: 7001 + index,
      username: `pool_${index + 1}`,
      enabled: true,
      createdAt,
      consecutiveFailures: 0,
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
  };
  await signIn(page, (request, route) => {
    if (state.failure) return failRequest(route, state.failure);
    if (request === "GET /v1/bots") return route.fulfill({ json: { items: state.bots } });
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
  await expect(page.getByText("40 work, 8 stopped", { exact: true })).toBeVisible();
  for (const { text } of reasons) await expect(page.getByText(text)).toHaveCount(1);
  await expect(page.getByText("Failures since the last success: 8")).toBeVisible();
  await expect(page.getByText(/^Last successful upload/)).toHaveCount(40);
  await expect(page.getByRole("button", { name: /^Retry bot/ })).toHaveCount(8);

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
  state.bots[7].lastFailureReason = "connection_failed";
  await expect(result).toContainText("Not done yet. Next try:", { timeout: 10_000 });
  await expect(retry).toHaveAttribute("data-pending");
  await expect(page.getByText("Telegram could not be reached.")).toHaveCount(2);

  state.job = { status: "discarded", attempt: 3, scheduledAt: createdAt };
  state.bots[7].lastFailureReason = "signed_out";
  await expect(result).toHaveText("The check failed.", { timeout: 10_000 });
  await expect(page.getByText("sign-in is no longer valid")).toHaveCount(2);
  await expect(retry).not.toHaveAttribute("data-pending");

  state.job = { status: "completed", attempt: 1, scheduledAt: createdAt };
  Object.assign(state.bots[7], {
    enabled: true,
    lastFailureReason: undefined,
    consecutiveFailures: 0,
  });
  await retry.click();
  await expect(result).toHaveText("Done. The bot works again.", { timeout: 10_000 });
  await expect(page.getByText("41 work, 7 stopped", { exact: true })).toBeVisible();
  await expect(retry).toHaveCount(0);
  expect(state.provisions).toHaveLength(2);
});

test("a bot that waits shows until when, and an old wait is not shown", async ({ page }) => {
  const state = await installBots(page);
  Object.assign(state.bots[8], {
    consecutiveFailures: 2,
    lastFailureReason: "rate_limited",
    retryAfter: new Date(Date.now() + 3_600_000).toISOString(),
  });
  Object.assign(state.bots[9], { retryAfter: createdAt, lastFailureReason: "connection_failed" });
  await page.goto("/settings/bots");
  await expect(page.getByText("39 work, 1 waiting, 8 stopped", { exact: true })).toBeVisible();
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
    await expect(page.getByText("40 work, 8 stopped", { exact: true })).toBeVisible();
  });
}

test("a failed refresh keeps the bots and shows a hint", async ({ page }) => {
  const state = await installBots(page);
  await page.goto("/settings/bots");
  await expect(page.getByText("40 work, 8 stopped", { exact: true })).toBeVisible();
  await page.getByRole("button", { name: "Delete bot pool_1", exact: true }).click();
  await page.getByRole("alertdialog").getByRole("button", { name: "Delete bot" }).click();
  const hint = page.getByRole("status").filter({ hasText: "last loaded state" });
  await expect(hint).toBeVisible({ timeout: 15_000 });
  await expect(page.getByText("40 work, 8 stopped", { exact: true })).toBeVisible();
  state.failure = undefined;
  await hint.getByRole("button", { name: "Retry" }).click();
  await expect(hint).toHaveCount(0);
});
