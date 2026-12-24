import { expect, test } from "@playwright/test";
import { ApiError, userMessage } from "../src/api/errors";
import { queryClient } from "../src/api/query-client";

test("an expired share or sign-in is not reported as an expired upload", () => {
  const text = (code: string) => userMessage(new ApiError({ status: 410, code, message: "" }));
  expect(text("upload_expired")).toContain("upload has expired");
  expect(text("share_expired")).toContain("share has expired");
  expect(text("login_expired")).toContain("sign-in attempt has expired");
});

test("a lost Telegram login asks to sign in again", () => {
  const text = (status: number, code: string) =>
    userMessage(new ApiError({ status, code, message: "" }));
  expect(text(503, "telegram_login_lost")).toBe(text(401, "unauthorized"));
  expect(text(503, "telegram_login_lost")).toContain("Sign in again");
});

test("a server error does not promise that nothing changed", () => {
  const text = userMessage(new ApiError({ status: 503, code: "", message: "" }));
  expect(text).toContain("check the result before you try again");
  expect(text).not.toContain("not changed");
});

test("a step with too many entries says what to do", () => {
  const text = (code: string) => userMessage(new ApiError({ status: 422, code, message: "" }));
  expect(text("trash_too_large")).toContain("smaller parts");
  expect(text("restore_too_large")).toContain("stays in the trash");
});

test("a long wait of Telegram is shown and not waited out", () => {
  const retry = queryClient.getDefaultOptions().queries?.retry as (n: number, e: Error) => boolean;
  const wait = (retryAfterSeconds: number) =>
    retry(0, new ApiError({ status: 503, code: "", message: "", retryAfterSeconds }));
  expect(wait(1)).toBe(true);
  expect(wait(3600)).toBe(false);
});
