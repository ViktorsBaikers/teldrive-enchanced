import { expect, type Page, test } from "@playwright/test";
import { type Failure, failRequest, fileEntry, signIn } from "./fixtures/signed-in";

const film = fileEntry("11111111-1111-4111-8111-111111111111", "film.mkv");

/** Notes every moment in which the page claims that there is nothing. */
async function watchForEmpty(page: Page) {
  await page.addInitScript(() => {
    const seen: string[] = [];
    Object.assign(window, { emptyClaims: seen });
    new MutationObserver(() => {
      const text = document.body?.innerText ?? "";
      if (/is empty|No Telegram bots|пуста/i.test(text)) seen.push(text);
    }).observe(document, { childList: true, subtree: true, characterData: true });
  });
  return () => page.evaluate(() => (window as unknown as { emptyClaims: string[] }).emptyClaims);
}

for (const failure of [500, 503, "no connection"] as Failure[]) {
  test(`a folder that fails with ${failure} says so and loads on Retry`, async ({ page }) => {
    let failing = true;
    let requests = 0;
    await signIn(page, (_, route) => {
      requests++;
      return failing ? failRequest(route, failure) : route.fulfill({ json: { items: [film] } });
    });
    const emptyClaims = await watchForEmpty(page);
    await page.goto("/files");
    const alert = page.getByRole("alert");
    await expect(alert).toContainText("This folder could not be loaded", { timeout: 15_000 });
    await expect(alert).toContainText(
      failure === "no connection" ? "could not reach the server" : "encountered a server error",
    );
    await expect(alert).not.toContainText("private detail");

    const retry = alert.getByRole("button", { name: "Retry" });
    await retry.focus();
    await page.keyboard.press("Enter");
    // The first load and a retry that fails as well; a server error is tried three times.
    const attempts = failure === "no connection" ? 2 : 6;
    await expect.poll(() => requests, { timeout: 15_000 }).toBe(attempts);
    await expect(retry).toBeFocused();
    failing = false;
    await expect(retry).not.toHaveAttribute("data-pending");
    await page.keyboard.press("Enter");
    await expect(page.getByRole("row", { name: /film\.mkv/ })).toBeVisible({ timeout: 15_000 });
    await expect(alert).toHaveCount(0);
    expect(await emptyClaims()).toEqual([]);
  });
}

test("a folder opened without a network says so and loads when the network is back", async ({
  page,
  context,
}) => {
  const folder = fileEntry("22222222-2222-4222-8222-222222222222", "Films", { kind: "folder" });
  await signIn(page, (_, route, url) =>
    route.fulfill({ json: { items: url.searchParams.get("parentId") ? [film] : [folder] } }),
  );
  await page.goto("/files");
  const row = page.getByRole("row", { name: /Films/ });
  await expect(row).toBeVisible();
  await page.route("**/api/v1/files?**", (route) => route.abort("internetdisconnected"));
  await context.setOffline(true);
  await row.press("Enter");
  await expect(page.getByRole("alert")).toContainText("could not reach the server", {
    timeout: 15_000,
  });
  await page.unroute("**/api/v1/files?**");
  await context.setOffline(false);
  await expect(page.getByRole("row", { name: /film\.mkv/ })).toBeVisible({ timeout: 15_000 });
});

test("a file that changed between two pages is shown once", async ({ page }) => {
  const files = Array.from({ length: 60 }, (_, index) =>
    fileEntry(
      `33333333-3333-4333-8333-${String(index).padStart(12, "0")}`,
      `film ${String(index).padStart(2, "0")}.mkv`,
    ),
  );
  await signIn(page, (_, route, url) =>
    route.fulfill({
      json: url.searchParams.has("cursor")
        ? { items: [files[25], ...files.slice(30)] }
        : { items: files.slice(0, 30), nextCursor: "next" },
    }),
  );
  await page.goto("/files");
  const list = page.getByRole("grid", { name: "Files and folders" });
  await expect(list.getByRole("row", { name: "film 00.mkv" })).toBeVisible();
  await expect(async () => {
    await list.evaluate((element) => element.scrollTo(0, element.scrollHeight));
    await expect(list.getByRole("row", { name: "film 59.mkv" })).toBeInViewport({ timeout: 200 });
  }).toPass({ timeout: 15_000 });
});

test("a return to the page shows what changed meanwhile, with few requests", async ({
  page,
  isMobile,
}) => {
  test.skip(isMobile, "the shortcut needs a keyboard");
  const files = Array.from({ length: 90 }, (_, index) =>
    fileEntry(
      `33333333-3333-4333-8333-${String(index).padStart(12, "0")}`,
      `film ${String(index).padStart(2, "0")}.mkv`,
    ),
  );
  let requests = 0;
  let failing = false;
  await page.clock.install();
  await signIn(page, (request, route, url) => {
    if (request !== "GET /v1/files") return route.fulfill({ json: { items: [] } });
    requests++;
    const start = Number(url.searchParams.get("cursor") ?? 0);
    if (failing && start === 60) return failRequest(route, 422);
    return route.fulfill({
      json: {
        items: files.slice(start, start + 30),
        nextCursor: start + 30 < files.length ? String(start + 30) : undefined,
      },
    });
  });
  const returnAfter = async (seconds: number) => {
    requests = 0;
    await page.clock.fastForward(seconds * 1000);
    await page.evaluate(() => window.dispatchEvent(new Event("visibilitychange")));
    await page.clock.runFor(500);
    await page.waitForTimeout(300);
  };
  await page.goto("/files");
  const list = page.getByRole("grid", { name: "Files and folders" });
  const first = list.getByRole("row", { name: "film 00.mkv" });
  await expect(first).toBeVisible();

  await returnAfter(5);
  expect(requests).toBe(0);
  files[1].name = "renamed elsewhere.mkv";
  await returnAfter(20);
  await expect(list.getByRole("row", { name: "renamed elsewhere.mkv" })).toBeVisible();
  expect(requests).toBe(1);

  await first.click();
  await first.press("F2");
  const dialog = page.getByRole("dialog", { name: "Rename item" });
  await expect(dialog).toBeVisible();
  await returnAfter(60);
  expect(requests).toBe(0);
  await dialog.getByRole("textbox").press("Escape");
  await expect(dialog).toBeHidden();

  // Each loaded page is a request of its own, and a long list has many.
  await expect(async () => {
    await list.evaluate((element) => element.scrollTo(0, element.scrollHeight));
    await page.clock.runFor(100);
    await expect(list.getByRole("row", { name: "film 89.mkv" })).toBeInViewport({ timeout: 200 });
  }).toPass({ timeout: 15_000 });
  await returnAfter(30);
  expect(requests).toBe(0);
  await returnAfter(20);
  expect(requests).toBe(3);

  // A reload that failed at its last page has asked for all of them, too.
  failing = true;
  await returnAfter(50);
  expect(requests).toBe(3);
  await returnAfter(30);
  expect(requests).toBe(0);
  await returnAfter(20);
  expect(requests).toBe(3);
});

test("a failed refresh keeps the list and shows a hint", async ({ page }) => {
  let failing = false;
  await signIn(page, (request, route) => {
    if (request === "POST /v1/folders") {
      failing = true;
      return route.fulfill({ status: 201, json: fileEntry(film.id, "new", { kind: "folder" }) });
    }
    return failing ? failRequest(route, 503) : route.fulfill({ json: { items: [film] } });
  });
  await page.goto("/files");
  const row = page.getByRole("row", { name: /film\.mkv/ });
  await expect(row).toBeVisible();
  await page.getByRole("button", { name: "New folder" }).click();
  await page.getByRole("dialog").getByRole("textbox").fill("new");
  await page.getByRole("dialog").getByRole("textbox").press("Enter");
  const hint = page.getByRole("status").filter({ hasText: "You see the last loaded state" });
  await expect(hint).toBeVisible({ timeout: 15_000 });
  await expect(row).toBeVisible();
  await expect(page.getByRole("alert")).toHaveCount(0);
  failing = false;
  await hint.getByRole("button", { name: "Retry" }).click();
  await expect(hint).toHaveCount(0);
  await expect(row).toBeVisible();
});

test("a page that fails keeps the menu, in the chosen language, and loads on Retry", async ({
  page,
  isMobile,
}) => {
  let failing = true;
  await signIn(
    page,
    (request, route) => {
      if (request === "GET /v1/files") return route.fulfill({ json: { items: [film] } });
      return failing ? failRequest(route, 503) : route.fulfill({ json: { items: [] } });
    },
    { appearance: { locale: "ru" } },
  );
  await page.goto("/settings/bots");
  const alert = page.getByRole("alert");
  await expect(alert).toContainText("Не удалось", { timeout: 15_000 });
  await expect(page.getByText("Something went wrong")).toHaveCount(0);
  if (isMobile)
    await expect(
      page.getByRole("button", { name: "Открыть навигацию", exact: true }),
    ).toBeVisible();
  else await expect(page.getByRole("link", { name: "Корзина" })).toBeVisible();
  failing = false;
  await alert.getByRole("button", { name: "Повторить" }).click();
  await expect(page.getByText("Telegram-боты не настроены.")).toBeVisible();
});

test("a server that fails from the start shows the error with the menu", async ({ page }) => {
  let failing = true;
  await signIn(page, (_, route) => route.fulfill({ json: { items: [film] } }));
  await page.route("**/api/v1/me", (route) =>
    failing ? failRequest(route, 503) : route.fallback(),
  );
  await page.goto("/files");
  const alert = page.getByRole("alert");
  await expect(alert).toContainText("This page could not be shown", { timeout: 15_000 });
  await expect(page.getByRole("textbox", { name: "Search files" })).toBeVisible();
  failing = false;
  await alert.getByRole("button", { name: "Retry" }).click();
  await expect(page.getByRole("row", { name: /film\.mkv/ })).toBeVisible({ timeout: 15_000 });
});
