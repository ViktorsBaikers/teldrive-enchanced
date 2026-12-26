import { readFileSync } from "node:fs";
import { expect, type Page, type Route, test } from "@playwright/test";
import type { components } from "../src/api/schema";
import { DATABASE_COPY_STRINGS } from "../src/lib/locales-database-copy";
import { startDownloadServer } from "./fixtures/download-server";
import type { PreferencesSeed } from "./fixtures/preferences";
import { failRequest, fileEntry, signIn } from "./fixtures/signed-in";

type Status = components["schemas"]["DatabaseCopyStatus"];
type Settings = Status["settings"];
type Run = Status["runs"][number];
type TestResult = components["schemas"]["DatabaseCopyTestResult"];

test.use({ timezoneId: "Europe/Riga" });

const OLD_KEY = "ssh-ed25519 SHA256:RSYpY07Wz1sWndchxMwjrhdBgFbGBp0uuwSKFg6w8Xk";
const NEW_KEY = "ssh-ed25519 SHA256:D4yaRLxreWmGIxFvUXK6kBejMDOYRDgcNQlb2LnFUPc";
const EMPTY: Settings = {
  enabled: false,
  minuteOfDay: 180,
  host: "",
  port: 22,
  username: "",
  folder: "",
  passwordSet: false,
  publicKey:
    "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIOC1lLe/bKeBIFQxeYaNS25fN6R7+LhM06ohfltrsSBI teldrive",
};
const READY: Settings = {
  ...EMPTY,
  host: "nas.example.test",
  username: "copies",
  folder: "/srv/teldrive-copies",
  passwordSet: true,
  hostKeyFingerprint: OLD_KEY,
  testedAt: "2026-07-20T10:00:00Z",
};
const good: Run = {
  id: "11111111-1111-4111-8111-111111111111",
  scheduled: true,
  state: "succeeded",
  startedAt: "2026-07-21T03:00:00Z",
  finishedAt: "2026-07-21T03:02:00Z",
  fileName: "teldrive-1.tar.gz.age",
  sizeBytes: 200 * 1024 * 1024,
  rows: 1200,
};
const running: Run = {
  id: "22222222-2222-4222-8222-222222222222",
  scheduled: false,
  state: "running",
  startedAt: "2026-07-22T10:00:00Z",
  fileName: "teldrive-2.tar.gz.age",
  sentBytes: 100 * 1024 * 1024,
  checkedBytes: 0,
};
const failed = (errorCode: string, errorMessage?: string): Run => ({
  id: "33333333-3333-4333-8333-333333333333",
  scheduled: true,
  state: "failed",
  startedAt: "2026-07-22T03:00:00Z",
  finishedAt: "2026-07-22T03:01:00Z",
  fileName: "teldrive-3.tar.gz.age",
  errorCode,
  errorMessage,
});

type State = {
  settings: Settings;
  runs: Run[];
  hold?: Status["hold"];
  calls: { request: string; body: unknown }[];
  /** Answers one request instead of the usual server. */
  answer?: (request: string, route: Route) => unknown;
  test?: (trust?: string) => TestResult;
};

async function install(page: Page, seed: Partial<State> = {}, preferences: PreferencesSeed = {}) {
  const state: State = { settings: EMPTY, runs: [], calls: [], ...seed };
  await signIn(
    page,
    (request, route) => {
      if (!request.includes("/v1/database-copy"))
        return route.fulfill({ json: { items: [], total: 0 } });
      const body = route.request().postDataJSON();
      if (!request.startsWith("GET")) state.calls.push({ request, body });
      const own = state.answer?.(request, route);
      if (own) return own;
      switch (request) {
        case "GET /v1/database-copy":
          return route.fulfill({
            json: {
              settings: state.settings,
              runs: state.runs,
              lastGood: state.runs.find((run) => run.state === "succeeded"),
              hold: state.hold,
              keptCopies: 14,
            } satisfies Status,
          });
        case "PUT /v1/database-copy": {
          const { password, ...change } = body;
          const { host, port, username, folder } = state.settings;
          const same =
            host === change.host &&
            port === change.port &&
            username === change.username &&
            folder === change.folder;
          state.settings = {
            ...state.settings,
            ...change,
            passwordSet: state.settings.passwordSet || Boolean(password),
            testedAt: same ? state.settings.testedAt : undefined,
          };
          return route.fulfill({ json: state.settings });
        }
        case "POST /v1/database-copy/test": {
          const result = state.test?.(body.trustFingerprint) ?? {
            succeeded: true,
            trusted:
              Boolean(state.settings.hostKeyFingerprint) || body.trustFingerprint === NEW_KEY,
            hostKeyFingerprint: state.settings.hostKeyFingerprint ?? NEW_KEY,
            freeBytes: 800 * 1024 ** 3,
          };
          if (result.succeeded && result.trusted)
            state.settings = {
              ...state.settings,
              hostKeyFingerprint: result.hostKeyFingerprint,
              testedAt: "2026-07-22T12:00:00Z",
            };
          return route.fulfill({ json: result });
        }
        case "DELETE /v1/database-copy/host-key":
          state.settings = {
            ...state.settings,
            enabled: false,
            hostKeyFingerprint: undefined,
            testedAt: undefined,
          };
          return route.fulfill({ status: 204 });
        case "POST /v1/database-copy/runs":
          state.runs = [running, ...state.runs];
          return route.fulfill({ status: 202, json: running });
      }
      return route.fulfill({ status: 404, json: {} });
    },
    preferences,
  );
  return state;
}

async function open(page: Page) {
  await page.goto("/settings/database-copy");
  await expect(page.getByRole("heading", { name: "Database copy", level: 1 })).toBeVisible();
}

const daily = (page: Page) => page.getByRole("switch", { name: "Daily copy" });
const button = (page: Page, name: string) => page.getByRole("button", { name, exact: true });

async function noOverflow(page: Page) {
  const wide = await page.evaluate(
    () => document.documentElement.scrollWidth - document.documentElement.clientWidth,
  );
  expect(wide).toBeLessThanOrEqual(0);
}

test("off and never set up: it says so and what is missing", async ({ page }) => {
  await install(page);
  await open(page);
  await expect(page.getByText("Off. Nothing is sent until you turn it on.")).toBeVisible();
  await expect(daily(page)).toBeDisabled();
  await expect(daily(page)).toHaveAccessibleDescription(/First fill in “Other machine”/);
  await expect(button(page, "Copy now")).toBeDisabled();
  await expect(button(page, "Download a copy")).toBeDisabled();
  await expect(button(page, "Download a copy")).toHaveAccessibleDescription(/set the password/);
  await expect(button(page, "Test the connection")).toBeDisabled();
  await expect(page.getByText("No copy has been made yet.")).toBeVisible();
  await expect(page.getByText(EMPTY.publicKey)).toBeVisible();
  await expect(page.getByText("Nobody can open a copy without this password")).toBeVisible();
  await noOverflow(page);
});

test("the way from nothing to a daily copy", async ({ page }) => {
  const state = await install(page);
  await open(page);
  await page.getByLabel("Host").fill(" nas.example.test ");
  await page.getByLabel("Port").fill("2222");
  await page.getByLabel("User").fill("copies");
  await page.getByLabel("Folder").fill("/srv/teldrive-copies");
  await page.getByLabel("New password").fill("correct horse battery");
  await page.getByLabel("Repeat the password").fill("correct horse battery");
  await page.getByLabel("Time of day").fill("04:30");
  await expect(button(page, "Test the connection")).toHaveAccessibleDescription(
    "Save your changes first.",
  );
  await button(page, "Save").click();
  await expect(page.getByText("Settings saved")).toBeVisible();
  const { timezoneOffset } = await page.evaluate(() => ({
    timezoneOffset: new Date().getTimezoneOffset(),
  }));
  expect(state.calls.at(-1)?.body).toEqual({
    enabled: false,
    minuteOfDay: 4 * 60 + 30 + timezoneOffset,
    host: "nas.example.test",
    port: 2222,
    username: "copies",
    folder: "/srv/teldrive-copies",
    password: "correct horse battery",
  });
  await expect(page.getByLabel("New password")).toHaveValue("");
  await expect(page.getByLabel("Time of day")).toHaveValue("04:30");
  await expect(daily(page)).toHaveAccessibleDescription(/First test the connection/);

  await button(page, "Test the connection").click();
  await expect(page.getByText("Compare this fingerprint before you trust")).toBeVisible();
  await expect(page.getByText(NEW_KEY)).toBeVisible();
  await expect(page.getByText("ssh-keygen -lf -")).toBeVisible();
  await expect(daily(page)).toBeDisabled();
  await button(page, "It is the same, trust this machine").click();
  await expect(page.getByText("This machine is trusted now.")).toBeVisible();
  expect(state.calls.at(-1)?.body).toEqual({ trustFingerprint: NEW_KEY });

  await daily(page).focus();
  await page.keyboard.press("Space");
  await expect(page.getByText("The daily copy is on")).toBeVisible();
  await expect(page.getByText("On, every day at 4:30 AM.")).toBeVisible();
  await expect(daily(page)).toBeChecked();
  expect(state.calls.at(-1)?.body).toMatchObject({ enabled: true, host: "nas.example.test" });
  expect(state.calls.at(-1)?.body).not.toHaveProperty("password");
});

test("waiting for the comparison of a fingerprint", async ({ page }) => {
  await install(page, {
    settings: { ...READY, hostKeyFingerprint: undefined, testedAt: undefined },
  });
  await open(page);
  await button(page, "Test the connection").click();
  await expect(page.getByText(NEW_KEY)).toBeVisible();
  await noOverflow(page);
});

test("wrong values stay in the form and are not sent", async ({ page }) => {
  const state = await install(page, { settings: READY });
  await open(page);
  await page.getByLabel("Port").fill("70000");
  await page.getByLabel("New password").fill("short");
  await page.getByLabel("Repeat the password").fill("other");
  await expect(page.getByLabel("Port")).toHaveAccessibleDescription(/1 to 65535/);
  await expect(page.getByLabel("New password")).toHaveAccessibleDescription(/12 characters/);
  await expect(page.getByLabel("Repeat the password")).toHaveAccessibleDescription(/not the same/);
  await button(page, "Save").click();
  await page.getByLabel("Port").fill("22");
  await page.getByLabel("New password").fill("correct horse battery");
  await page.getByLabel("Repeat the password").fill("");
  await button(page, "Save").click();
  await expect(page.getByLabel("Repeat the password")).toHaveAccessibleDescription(/not the same/);
  expect(state.calls).toEqual([]);
});

test("another machine turns the daily copy off and says so before", async ({ page }) => {
  const state = await install(page, { settings: { ...READY, enabled: true }, runs: [good] });
  await open(page);
  await expect(page.getByText("With another machine, user or folder")).toHaveCount(0);
  await page.getByLabel("Folder").fill("/srv/other");
  await expect(page.getByText("With another machine, user or folder")).toBeVisible();
  await button(page, "Save").click();
  await expect(daily(page)).not.toBeChecked();
  expect(state.calls.at(-1)?.body).toMatchObject({ enabled: false, folder: "/srv/other" });
});

test("on with good copies", async ({ page, isMobile }) => {
  await install(page, { settings: { ...READY, enabled: true }, runs: [good] });
  await open(page);
  const table = page.getByRole("grid", { name: "Copies" });
  await expect(table.getByText("Good")).toBeVisible();
  await expect(table.getByText("200.0 MB")).toBeVisible();
  if (!isMobile) await expect(table.getByText("Daily")).toBeVisible();
  await expect(page.getByText(/Last good copy: 7\/21\/2026/)).toBeVisible();
  await noOverflow(page);
});

test("a copy is downloaded by the browser itself", async ({ page, baseURL }) => {
  const server = await startDownloadServer(baseURL ?? "", "/api/v1/database-copy/download");
  try {
    await install(page, {
      settings: READY,
      answer: (request, route) =>
        request === "POST /v1/database-copy/download" ? route.continue() : undefined,
    });
    await page.goto(`${server.origin}/settings/database-copy`);
    const download = page.waitForEvent("download");
    await button(page, "Download a copy").click();
    expect(await (await download).failure()).toBeNull();
    expect(server.requests).toHaveLength(1);
    // What the server needs to tell its own page from a link on another site, also over plain HTTP.
    expect(server.requests[0]).toMatchObject({
      method: "POST",
      headers: { origin: server.origin },
    });
    await expect(page.getByText("The copy could not be downloaded")).toHaveCount(0);
  } finally {
    await server.close();
  }
});

test("a refused download is explained on the page", async ({ page }) => {
  await install(page, {
    settings: READY,
    answer: (request, route) =>
      request === "POST /v1/database-copy/download"
        ? route.fulfill({
            status: 409,
            json: { error: { code: "database_copy_running", message: "running" } },
          })
        : undefined,
  });
  await open(page);
  await button(page, "Download a copy").click();
  await expect(page.getByText("The copy could not be downloaded")).toBeVisible();
  await expect(page).toHaveURL(/settings\/database-copy$/);
});

test("nothing is deleted in Telegram while the workers are held", async ({ page }) => {
  const held = {
    status: 409,
    json: { error: { code: "workers_held", message: "the text of the server" } },
  };
  await signIn(page, (request, route) => {
    if (request.startsWith("DELETE")) return route.fulfill(held);
    if (request === "GET /v1/channels")
      return route.fulfill({
        json: {
          items: [
            { id: 9001, name: "Old", selected: false, partCount: 0, createdAt: good.startedAt },
          ],
        },
      });
    if (request === "GET /v1/files")
      return route.fulfill({
        json: { items: [fileEntry(crypto.randomUUID(), "a.txt", { status: "trashed" })], total: 1 },
      });
    return route.fulfill({ json: { items: [], total: 0 } });
  });
  const reason = page.getByText(/Teldrive deletes nothing in Telegram until/);
  await page.goto("/settings/channels");
  await page.getByRole("button", { name: "Delete Old" }).click();
  await page.getByRole("alertdialog").getByRole("button", { name: "Delete" }).click();
  await expect(reason).toBeVisible();
  await page.goto("/trash");
  await button(page, "Clean trash").click();
  await page.getByRole("alertdialog").getByRole("button", { name: "Clean trash" }).click();
  await expect(reason).toBeVisible();
});

test("a copy that is running shows how far it is", async ({ page }) => {
  const state = await install(page, { settings: READY, runs: [good] });
  await open(page);
  await button(page, "Copy now").click();
  const bar = page.getByRole("progressbar", { name: "A copy is being made" });
  await expect(bar).toHaveAttribute("aria-valuenow", "25");
  await expect(page.getByText("Sent: 100.0 MB")).toBeVisible();
  await expect(button(page, "Copy now")).toBeDisabled();
  await expect(button(page, "Download a copy")).toBeDisabled();
  await expect(button(page, "Test the connection")).toBeDisabled();
  state.runs = [
    { ...running, sentBytes: 200 * 1024 * 1024, checkedBytes: 100 * 1024 * 1024 },
    good,
  ];
  await expect(page.getByText("Checking what arrived: 100.0 MB of 200.0 MB")).toBeVisible();
  await expect(bar).toHaveAttribute("aria-valuenow", "75");
  await noOverflow(page);
});

test("a copy ends without a reload", async ({ page }) => {
  const state = await install(page, { settings: READY, runs: [{ ...running, sentBytes: 0 }] });
  await open(page);
  await expect(page.getByText("Reading the database")).toBeVisible();
  state.runs = [{ ...running, state: "succeeded", sizeBytes: 1024, finishedAt: running.startedAt }];
  await expect(page.getByText(/Last good copy/)).toBeVisible();
  await expect(page.getByRole("progressbar")).toHaveCount(0);
  await expect(button(page, "Copy now")).toBeEnabled();
});

test("a failed copy names the next step", async ({ page }) => {
  await install(page, {
    settings: { ...READY, enabled: true },
    runs: [failed("disk_full", "write the copy: no space left on device"), good],
  });
  await open(page);
  const table = page.getByRole("grid", { name: "Copies" });
  await expect(table.getByText("Failed", { exact: true })).toBeVisible();
  await expect(table.getByText("Make room there, then try again.")).toBeVisible();
  await expect(table.getByText("no space left on device")).toBeVisible();
  await noOverflow(page);
});

test("a failed test names the next step", async ({ page }) => {
  await install(page, {
    settings: READY,
    test: () => ({
      succeeded: false,
      trusted: false,
      errorCode: "login_refused",
      errorMessage: "ssh: unable to authenticate",
    }),
  });
  await open(page);
  await button(page, "Test the connection").click();
  await expect(page.getByText("The test failed")).toBeVisible();
  await expect(page.getByText("does not accept the key of Teldrive")).toBeVisible();
});

test("a changed host key is loud and needs a deliberate step", async ({ page }) => {
  const state = await install(page, {
    settings: { ...READY, enabled: true },
    runs: [failed("host_key_changed"), good],
  });
  state.test = (trust) =>
    state.settings.hostKeyFingerprint
      ? {
          succeeded: false,
          trusted: false,
          hostKeyFingerprint: NEW_KEY,
          errorCode: "host_key_changed",
        }
      : { succeeded: true, trusted: trust === NEW_KEY, hostKeyFingerprint: NEW_KEY };
  await open(page);
  const alert = page.getByRole("alert").filter({ hasText: "shows another host key" });
  await expect(alert).toContainText(OLD_KEY);
  await button(page, "Test the connection").click();
  await expect(alert).toContainText(NEW_KEY);
  await noOverflow(page);
  await alert.getByRole("button", { name: "Accept a new host key" }).click();
  const dialog = page.getByRole("alertdialog");
  await dialog.getByRole("button", { name: "Cancel" }).click();
  await expect(dialog).toHaveCount(0);
  expect(state.calls.filter((call) => call.request.startsWith("DELETE"))).toEqual([]);
  await alert.getByRole("button", { name: "Accept a new host key" }).click();
  await dialog.getByRole("button", { name: "Forget and test" }).click();
  await expect(alert).toHaveCount(0);
  await expect(page.getByText("Compare this fingerprint before you trust")).toBeVisible();
  await expect(daily(page)).not.toBeChecked();
  await button(page, "It is the same, trust this machine").click();
  await expect(page.getByText("This machine is trusted now.")).toBeVisible();
  await expect(alert).toHaveCount(0);
});

test("the warning about a changed host key", async ({ page }) => {
  await install(page, {
    settings: { ...READY, enabled: true },
    runs: [failed("host_key_changed"), good],
    test: () => ({
      succeeded: false,
      trusted: false,
      hostKeyFingerprint: NEW_KEY,
      errorCode: "host_key_changed",
    }),
  });
  await open(page);
  await button(page, "Test the connection").click();
  await expect(page.getByRole("alert").filter({ hasText: NEW_KEY })).toBeVisible();
});

test("a restored database says that the workers are off", async ({ page }) => {
  await install(page, {
    settings: READY,
    hold: { copiedAt: "2026-07-21T03:00:00Z", restoredAt: "2026-07-22T09:00:00Z" },
  });
  await open(page);
  await expect(page.getByText("The background workers are off")).toBeVisible();
  await expect(page.getByText("teldrive resume-workers", { exact: true })).toBeVisible();
  await noOverflow(page);
});

test("an administrator who is not the owner sees no form and asks for nothing", async ({
  page,
}) => {
  const asked: string[] = [];
  await install(page, {
    answer: (request) => {
      asked.push(request);
      return undefined;
    },
  });
  await page.route("**/api/v1/me", (route) =>
    route.fulfill({
      json: {
        userId: 1002,
        displayName: "Admin",
        premium: false,
        role: "admin",
        capabilities: ["files.read", "system.manageUsers", "system.maintenance"],
        createdAt: "2026-07-22T12:00:00Z",
      },
    }),
  );
  await open(page);
  await expect(page.getByText("Only for the owner of this installation")).toBeVisible();
  await expect(page.getByRole("switch")).toHaveCount(0);
  await expect(page.getByRole("link", { name: "Database copy" })).toHaveCount(0);
  expect(asked).toEqual([]);
});

test("loading, then an error with a way to try again", async ({ page }) => {
  let release = () => {};
  const wait = new Promise<void>((resolve) => {
    release = resolve;
  });
  let broken = true;
  await install(page, {
    answer: (request, route) =>
      broken && request === "GET /v1/database-copy"
        ? wait.then(() => failRequest(route, 503))
        : undefined,
  });
  await open(page);
  await expect(page.getByRole("status", { name: "Loading the database copy" })).toBeVisible();
  release();
  const error = page.getByRole("alert").filter({ hasText: "could not be loaded" });
  await expect(error).toBeVisible({ timeout: 30_000 });
  await expect(page.getByText("private detail")).toHaveCount(0);
  await expect(page.getByRole("switch")).toHaveCount(0);
  broken = false;
  await error.getByRole("button").click();
  await expect(daily(page)).toBeVisible();
});

test("a refusal of the server is said in the words of the page", async ({ page }) => {
  await install(page, {
    settings: READY,
    answer: (request, route) =>
      request === "POST /v1/database-copy/runs"
        ? route.fulfill({
            status: 409,
            json: { error: { code: "database_copy_running", message: "raw text of the server" } },
          })
        : undefined,
  });
  await open(page);
  await button(page, "Copy now").click();
  await expect(page.getByText("The copy could not be started")).toBeVisible();
  await expect(page.getByText("is already running. Wait until it has ended.")).toBeVisible();
  await expect(page.getByText("raw text of the server")).toHaveCount(0);
});

test("the settings lead to the page", async ({ page, isMobile }) => {
  await install(page);
  await page.goto("/settings");
  if (isMobile) await page.getByRole("button", { name: "Open settings navigation" }).click();
  await page.getByRole("link", { name: "Database copy" }).click();
  await expect(page).toHaveURL(/\/settings\/database-copy$/);
});

test("the page in Russian fits", async ({ page }) => {
  await install(
    page,
    { settings: { ...READY, enabled: true }, runs: [failed("folder_unusable"), good] },
    { appearance: { locale: "ru" } },
  );
  await page.goto("/settings/database-copy");
  await expect(page.getByRole("heading", { name: "Копия базы", level: 1 })).toBeVisible();
  await expect(page.getByText("Папку на другой машине нельзя использовать.")).toBeVisible();
  await noOverflow(page);
});

test("every failure code of the server has a sentence", () => {
  const source = readFileSync("../internal/backup/service.go", "utf8");
  const start = source.indexOf("errorCodes = ");
  const codes = [...source.slice(start, source.indexOf("\n}\n", start)).matchAll(/"([a-z_]+)"/g)]
    .map((match) => match[1])
    .concat("interrupted", "failed");
  expect(codes.length).toBeGreaterThan(10);
  for (const strings of Object.values(DATABASE_COPY_STRINGS))
    for (const code of codes) expect(strings[`dbCopy.error.${code}`], code).toBeTruthy();
});
