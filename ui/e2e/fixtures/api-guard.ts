import type { BrowserContext } from "@playwright/test";

// Context routes run only after every page route fell through, so this answers API requests
// no fixture handled. Matching on the pathname keeps Vite modules under /src/api/ untouched.
export async function installApiGuard(context: BrowserContext): Promise<{ escaped: string[] }> {
  const escaped: string[] = [];
  await context.route(
    (url) => url.pathname.startsWith("/api/"),
    (route) => {
      escaped.push(route.request().url());
      return route.fulfill({
        status: 599,
        json: { error: { code: "escaped_request", message: "No fixture route handled this" } },
      });
    },
  );
  return { escaped };
}
