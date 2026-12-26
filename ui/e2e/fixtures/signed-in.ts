import type { Page, Route } from "@playwright/test";
import { installPreferencesApi, type PreferencesSeed } from "./preferences";

const now = "2026-07-22T12:00:00Z";

export function fileEntry(id: string, name: string, extra: Record<string, unknown> = {}) {
  return {
    id,
    name,
    kind: "file",
    mimeType: "text/plain",
    size: 32,
    encryption: false,
    status: "active",
    modTime: now,
    generation: 1,
    createdAt: now,
    updatedAt: now,
    ...extra,
  };
}

/** A signed-in owner. handle answers the other API requests by "METHOD /path". */
export async function signIn(
  page: Page,
  handle: (request: string, route: Route, url: URL) => unknown,
  preferences: PreferencesSeed = {},
) {
  await page.route("**/api/v1/**", (route) => {
    const url = new URL(route.request().url());
    const request = `${route.request().method()} ${url.pathname.replace("/api", "")}`;
    if (request === "GET /v1/me")
      return route.fulfill({
        json: {
          userId: 1001,
          displayName: "Playwright User",
          premium: false,
          role: "owner",
          capabilities: ["files.read", "files.write", "files.share", "system.owner"],
          createdAt: now,
        },
      });
    if (request === "GET /v1/me/photo") return route.fulfill({ status: 404, json: {} });
    // The navigation asks on every page.
    if (request === "GET /v1/storage/broken-files")
      return route.fulfill({ json: { items: [], total: 0 } });
    if (request === "GET /v1/problems")
      return route.fulfill({
        json: { items: [], total: 0, checkedAt: now, logSince: now },
      });
    return handle(request, route, url);
  });
  await installPreferencesApi(page, preferences);
}

export type Failure = 500 | 503 | "no connection";

export function failRequest(route: Route, failure: Failure) {
  if (failure === "no connection") return route.abort("connectionrefused");
  return route.fulfill({
    status: failure,
    json: { error: { code: "service_unavailable", message: "private detail" } },
  });
}
