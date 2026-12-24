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
  const [request, lost, task, bot, token, owner, flood, unknown] = problems.map((_, index) =>
    rows.nth(index),
  );

  await expect(request).toContainText("The server could not carry out a request.");
  await expect(request).toContainText("Count: 4");
  await expect(request).toContainText("Request ID: 4f6c2f0e-request");
  await expect(request).toContainText(
    "http.request · uploadPart · service_unavailable · HTTP 500 · SQLSTATE 42P01",
  );
  await expect(lost).toContainText("gone from Telegram. Last file: holiday.mkv");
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
  expect(await page.evaluate(() => document.documentElement.scrollWidth <= window.innerWidth)).toBe(
    true,
  );
});

test("the navigation counts new problems until the page was open", async ({ page, isMobile }) => {
  const state = await install(page, problems);
  await page.goto("/shared");
  if (isMobile)
    await expect(
      page.getByRole("button", { name: "Open navigation. New problems: 8" }),
    ).toBeVisible();
  await openMenu(page, isMobile);
  await expect(page.getByRole("img", { name: "New problems: 8" })).toBeVisible();
  await page.getByRole("link", { name: /^Problems/ }).click();
  await expect(page.getByText("New", { exact: true })).toHaveCount(8);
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
