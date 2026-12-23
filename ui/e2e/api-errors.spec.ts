import { expect, test } from "@playwright/test";
import { ApiError, userMessage } from "../src/api/errors";

test("an expired share or sign-in is not reported as an expired upload", () => {
  const text = (code: string) => userMessage(new ApiError({ status: 410, code, message: "" }));
  expect(text("upload_expired")).toContain("upload has expired");
  expect(text("share_expired")).toContain("share has expired");
  expect(text("login_expired")).toContain("sign-in attempt has expired");
});
