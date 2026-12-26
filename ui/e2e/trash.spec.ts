import { expect, type Page, test } from "@playwright/test";
import { failRequest, fileEntry, signIn } from "./fixtures/signed-in";

const id = (n: number) => `10000000-0000-4000-8000-${String(n).padStart(12, "0")}`;

/** 300 deleted films in pages of 100. Film 7 cannot come back by its name, film 150 by its folder. */
async function installTrash(page: Page, count = 300) {
  const refusals: Record<string, string> = {
    [id(7)]: "name_conflict",
    [id(150)]: "parent_unavailable",
  };
  const state = {
    trashed: Array.from({ length: count }, (_, index) =>
      fileEntry(id(index + 1), `Film ${index + 1}.mkv`, { status: "trashed" }),
    ),
    restores: [] as string[][],
    lists: 0,
    pageSize: 100,
    holdMore: false, // no answer for a page after the first
    failList: false,
    failFrom: Number.POSITIVE_INFINITY,
    failRestore: false,
    olderCopies: {} as Record<string, ReturnType<typeof fileEntry>[]>,
  };
  await signIn(page, (request, route, url) => {
    if (request === "GET /v1/files") {
      state.lists++;
      // The cursor names the last entry of the page, as on the server.
      const after = Number(url.searchParams.get("cursor") ?? 0);
      if (state.holdMore && after > 0) return;
      const found = state.trashed.findIndex((file) => Number(file.id.slice(-12)) > after);
      const start = found < 0 ? state.trashed.length : found;
      if (state.failList || start >= state.failFrom) return failRequest(route, 503);
      const next = start + state.pageSize;
      return route.fulfill({
        json: {
          items: state.trashed.slice(start, next),
          nextCursor:
            next < state.trashed.length
              ? String(Number(state.trashed[next - 1].id.slice(-12)))
              : undefined,
        },
      });
    }
    if (request === "POST /v1/files/bulk/restore") {
      const { fileIds } = route.request().postDataJSON() as { fileIds: string[] };
      state.restores.push(fileIds);
      if (state.failRestore) return failRequest(route, 500);
      state.trashed = state.trashed.filter(
        (file) => !fileIds.includes(file.id) || file.id in refusals,
      );
      return route.fulfill({
        json: {
          results: fileIds.map((fileId) => ({
            fileId,
            status: refusals[fileId] ?? "restored",
            olderCopies: state.olderCopies[fileId],
          })),
        },
      });
    }
    const single = request.match(/^POST \/v1\/files\/(.+)\/restore$/)?.[1];
    if (single) {
      state.restores.push([single]);
      if (state.failRestore) return failRequest(route, 500);
      const olderCopies = state.olderCopies[single] ?? [];
      const file = state.trashed.find((entry) => entry.id === single);
      state.trashed = [...olderCopies, ...state.trashed.filter((entry) => entry !== file)];
      return route.fulfill({ json: { ...file, status: "active", olderCopies } });
    }
    return route.fulfill({ status: 404, json: {} });
  });
  return state;
}

const list = (page: Page) => page.getByRole("grid", { name: "Items in the trash" });

test("all 300 deleted files come back in one action and the refused ones are named", async ({
  page,
}) => {
  const state = await installTrash(page);
  await page.goto("/trash");
  await expect(list(page).getByRole("row", { name: "Film 1.mkv", exact: true })).toBeVisible();
  await expect(page.getByRole("button", { name: /Restore selected/ })).toHaveCount(0);

  await page.getByRole("button", { name: "Select all" }).focus();
  await page.keyboard.press("Enter");
  const restore = page.getByRole("button", { name: "Restore selected (300)" });
  await expect(restore).toBeInViewport();
  await restore.focus();
  await page.keyboard.press("Enter");

  await expect(page.getByText("Restored: 298", { exact: true })).toBeVisible();
  expect(state.restores).toHaveLength(1);
  expect(new Set(state.restores[0]).size).toBe(300);
  const refused = page.getByRole("alert");
  await expect(refused).toContainText("Not restored: 2");
  await expect(refused.getByRole("listitem")).toHaveText(["Film 7.mkv", "Film 150.mkv"]);
  await expect(refused).toContainText("Another item has this name");
  await expect(refused).toContainText("The original folder is in the trash or deleted");
  await expect(list(page).getByRole("row")).toHaveCount(2);
  await expect(page.getByRole("button", { name: "Select all" })).toBeFocused();
  expect(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth)).toBe(true);
  await refused.getByRole("button", { name: "Close" }).click();
  await expect(refused).toHaveCount(0);
});

test("scrolling reaches the last deleted file and rows are selected by keyboard", async ({
  page,
}) => {
  const state = await installTrash(page);
  await page.goto("/trash");
  const last = list(page).getByRole("row", { name: "Film 300.mkv", exact: true });
  await expect(async () => {
    await list(page).evaluate((element) => element.scrollTo(0, element.scrollHeight));
    await expect(last).toBeInViewport({ timeout: 200 });
  }).toPass();
  await last.focus();
  await page.keyboard.press("Space");
  await page.keyboard.press("ArrowUp");
  await page.keyboard.press("Space");
  await page.getByRole("button", { name: "Restore selected (2)" }).click();
  await expect(page.getByText("Restored: 2", { exact: true })).toBeVisible();
  expect(state.restores).toEqual([[id(299), id(300)]]);
});

test("a trash that cannot be loaded is not called empty", async ({ page }) => {
  const state = await installTrash(page);
  state.failList = true;
  await page.goto("/trash");
  const alert = page.getByRole("alert");
  await expect(alert).toContainText("This list could not be loaded", { timeout: 15_000 });
  await expect(page.getByText("Trash is empty")).toHaveCount(0);
  state.failList = false;
  await alert.getByRole("button", { name: "Retry" }).click();
  await expect(list(page).getByRole("row", { name: "Film 1.mkv", exact: true })).toBeVisible();

  state.failList = true;
  await page.getByRole("button", { name: "Refresh" }).click();
  await expect(page.getByRole("status").filter({ hasText: "last loaded state" })).toBeVisible({
    timeout: 15_000,
  });
  await expect(list(page).getByRole("row", { name: "Film 1.mkv", exact: true })).toBeVisible();
});

test("Select all selects nothing when a page of the trash fails", async ({ page }) => {
  const state = await installTrash(page);
  state.failFrom = 200;
  await page.goto("/trash");
  await page.getByRole("button", { name: "Select all" }).click();
  await expect(page.getByText("More results could not be loaded.")).toBeVisible({
    timeout: 15_000,
  });
  await expect(page.getByRole("button", { name: /Restore selected/ })).toHaveCount(0);
  state.failFrom = Number.POSITIVE_INFINITY;
  await page.getByRole("button", { name: "Retry" }).click();
  await expect(page.getByText("More results could not be loaded.")).toHaveCount(0);
  await page.getByRole("button", { name: "Select all" }).click();
  await expect(page.getByRole("button", { name: "Restore selected (300)" })).toBeVisible();
});

test("a restored folder names the older copies that stay in the trash", async ({ page }) => {
  const state = await installTrash(page);
  state.olderCopies = {
    [id(1)]: [fileEntry(id(901), "older film.mkv", { status: "trashed" })],
    [id(2)]: [fileEntry(id(902), "older episode.mkv", { status: "trashed" })],
  };
  await page.goto("/trash");
  await list(page)
    .getByRole("row", { name: "Film 1.mkv", exact: true })
    .getByRole("button", { name: "Restore" })
    .click();
  const kept = page.getByRole("alert");
  await expect(kept.getByRole("listitem")).toHaveText(["older film.mkv"]);
  await expect(kept).toContainText("An older copy");
  const row = list(page).getByRole("row", { name: "older film.mkv", exact: true });
  await expect(row.getByRole("button", { name: "Delete forever" })).toBeVisible();

  await list(page)
    .getByRole("row", { name: "Film 2.mkv", exact: true })
    .locator('[data-slot="checkbox-control"]')
    .click();
  await page.getByRole("button", { name: "Restore selected (1)" }).click();
  await expect(kept.getByRole("listitem")).toHaveText(["older episode.mkv"]);
});

test("restoring from a large trash does not load it again", async ({ page }) => {
  const state = await installTrash(page, 1200);
  await page.goto("/trash");
  await page.getByRole("button", { name: "Select all" }).click();
  await expect(page.getByRole("button", { name: "Restore selected (1200)" })).toBeVisible();
  expect(state.lists).toBe(12);
  const first = list(page).getByRole("row", { name: "Film 1.mkv", exact: true });
  await first.getByRole("button", { name: "Restore" }).click();
  await expect(first).toHaveCount(0);
  await page.getByRole("button", { name: "Restore selected (1199)" }).click();
  await expect(page.getByText("Restored: 1197", { exact: true })).toBeVisible();
  await expect(list(page).getByRole("row")).toHaveCount(2);
  expect(state.restores.map((ids) => ids.length)).toEqual([1, 500, 500, 199]);
  expect(state.lists).toBe(12);
});

test("an older copy that the server lists again on a later page is shown once", async ({
  page,
}) => {
  const state = await installTrash(page);
  // Folders come first, so the copy of a file lies behind the loaded page.
  state.olderCopies = { [id(1)]: [state.trashed[199]] };
  state.holdMore = true;
  await page.goto("/trash");
  await list(page)
    .getByRole("row", { name: "Film 1.mkv", exact: true })
    .getByRole("button", { name: "Restore" })
    .click();
  const copy = list(page).getByRole("row", { name: "Film 200.mkv", exact: true });
  await expect(copy).toBeVisible();
  state.trashed = state.trashed.filter((file, index) => file.id !== id(200) || index > 0);
  state.holdMore = false;
  await page.getByRole("button", { name: "Select all" }).click();
  await expect(page.getByRole("button", { name: "Restore selected (299)" })).toBeVisible();
  await expect(copy).toHaveCount(1);
});

test("the rest of the trash follows when all loaded rows came back", async ({ page }) => {
  const state = await installTrash(page);
  state.holdMore = true;
  state.pageSize = 2;
  await page.goto("/trash");
  await list(page).getByRole("row", { name: "Film 1.mkv", exact: true }).focus();
  await page.keyboard.press("Space");
  await page.keyboard.press("ArrowDown");
  await page.keyboard.press("Space");
  const restore = page.getByRole("button", { name: "Restore selected (2)" });
  await expect(restore).toBeVisible();
  state.holdMore = false;
  await restore.click();
  await expect(page.getByText("Restored: 2", { exact: true })).toBeVisible();
  await expect(list(page).getByRole("row", { name: "Film 3.mkv", exact: true })).toBeVisible();
});

for (const failRestore of [false, true]) {
  test(`a change made while the browser says offline is sent once, failing: ${failRestore}`, async ({
    page,
  }) => {
    const state = await installTrash(page);
    state.failRestore = failRestore;
    await page.goto("/trash");
    const row = list(page).getByRole("row", { name: "Film 1.mkv", exact: true });
    await expect(row).toBeVisible();
    await page.evaluate(() => window.dispatchEvent(new Event("offline")));
    await row.getByRole("button", { name: "Restore" }).click();
    await expect(
      page.getByText(failRestore ? "File could not be restored" : "Film 1.mkv restored"),
    ).toBeVisible();
    await page.evaluate(() => window.dispatchEvent(new Event("online")));
    await page.waitForTimeout(500);
    expect(state.restores).toEqual([[id(1)]]);
  });
}

test("a failed restore keeps the selection", async ({ page }) => {
  const state = await installTrash(page);
  state.failRestore = true;
  await page.goto("/trash");
  await list(page)
    .getByRole("row", { name: "Film 2.mkv", exact: true })
    .locator('[data-slot="checkbox-control"]')
    .click();
  await page.getByRole("button", { name: "Restore selected (1)" }).click();
  await expect(page.getByText("File could not be restored")).toBeVisible();
  await expect(page.getByRole("button", { name: "Restore selected (1)" })).toBeEnabled();
});
