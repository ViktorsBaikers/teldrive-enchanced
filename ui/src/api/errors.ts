import { type AppLocale, isAppLocale, translate } from "@/lib/locales";

export type ApiErrorDetails = Record<string, unknown>;

export class ApiError extends Error {
  readonly status: number;
  readonly code: string;
  readonly details?: ApiErrorDetails;
  readonly requestId?: string;
  readonly retryAfterSeconds?: number;

  constructor({
    status,
    code,
    message,
    details,
    requestId,
    retryAfterSeconds,
  }: {
    status: number;
    code: string;
    message: string;
    details?: ApiErrorDetails;
    requestId?: string;
    retryAfterSeconds?: number;
  }) {
    super(message);
    this.name = "ApiError";
    this.status = status;
    this.code = code;
    this.details = details;
    this.requestId = requestId;
    this.retryAfterSeconds = retryAfterSeconds;
  }

  get retryable() {
    return this.status === 408 || this.status === 425 || this.status === 429 || this.status >= 500;
  }
}

function envelope(
  error: unknown,
): { code?: unknown; message?: unknown; details?: unknown } | undefined {
  if (!error || typeof error !== "object") return undefined;
  const candidate = error as { error?: unknown };
  if (!candidate.error || typeof candidate.error !== "object") return undefined;
  return candidate.error as { code?: unknown; message?: unknown; details?: unknown };
}

export function normalizeApiError(error: unknown, response?: Response): ApiError {
  if (error instanceof ApiError) return error;
  const parsed = envelope(error);
  const status = response?.status ?? 0;
  const requestId = response?.headers.get("X-Request-ID") ?? undefined;
  const retryAfter = Number(response?.headers.get("Retry-After"));
  const fallback =
    error instanceof Error
      ? error.message
      : status
        ? `Request failed with status ${status}`
        : "Network request failed";
  return new ApiError({
    status,
    code:
      typeof parsed?.code === "string" ? parsed.code : status ? `http_${status}` : "network_error",
    message: typeof parsed?.message === "string" ? parsed.message : fallback,
    details:
      parsed?.details && typeof parsed.details === "object"
        ? (parsed.details as ApiErrorDetails)
        : undefined,
    requestId,
    retryAfterSeconds: Number.isFinite(retryAfter) ? retryAfter : undefined,
  });
}

type ApiResult<T> = { data?: T; error?: unknown; response: Response };

export async function unwrap<T>(result: ApiResult<T> | Promise<ApiResult<T>>): Promise<T> {
  const { data, error, response } = await result;
  if (error !== undefined || !response.ok) throw normalizeApiError(error, response);
  if (data === undefined && response.status !== 204) {
    throw new ApiError({
      status: response.status,
      code: "invalid_response",
      message: "The server returned an incomplete response.",
    });
  }
  return data as T;
}

export function isUnauthorized(error: unknown) {
  return error instanceof ApiError && error.status === 401;
}

export function invalidResponse(
  message = "The server returned data that does not match the current OpenAPI contract.",
) {
  return new ApiError({ status: 200, code: "invalid_response", message });
}

// LocaleProvider mirrors the chosen language there; callers outside React have no other source.
function currentLocale(): AppLocale {
  const language = typeof document === "undefined" ? undefined : document.documentElement.lang;
  return isAppLocale(language) ? language : "en";
}

export function userMessage(error: unknown): string {
  const normalized = normalizeApiError(error);
  switch (normalized.code) {
    case "copy_failed":
      return translate(currentLocale(), "files.copyFailed");
    case "trash_too_large":
      return translate(currentLocale(), "files.trashTooLarge");
    case "restore_too_large":
      return translate(currentLocale(), "files.restoreTooLarge");
    case "library_check_running":
      return translate(currentLocale(), "errors.libraryCheckRunning");
    case "content_unavailable":
      return translate(currentLocale(), "errors.contentUnavailable");
    case "upload_expired":
      return translate(currentLocale(), "errors.uploadExpired");
    case "share_expired":
      return translate(currentLocale(), "errors.shareExpired");
    case "login_expired":
      return translate(currentLocale(), "errors.loginExpired");
    case "telegram_login_lost":
      return translate(currentLocale(), "errors.signInExpired");
    case "workers_held":
      return translate(currentLocale(), "errors.workersHeld");
    case "request_too_large":
      return translate(currentLocale(), "errors.requestTooLarge");
  }
  switch (normalized.status) {
    case 0:
      return translate(currentLocale(), "errors.unreachable");
    case 400:
      return normalized.message || "The request was not valid.";
    case 401:
      return translate(currentLocale(), "errors.signInExpired");
    case 403:
      return translate(currentLocale(), "errors.forbidden");
    case 404:
      return translate(currentLocale(), "errors.notFound");
    case 409:
      return normalized.message || "That change conflicts with an existing item.";
    case 410:
      return "This upload or share has expired.";
    case 412:
      return "This item changed on another device. Refresh before trying again.";
    case 413:
      return "The selected file is larger than the server allows.";
    case 416:
      return "The requested file range is not available.";
    case 422:
      return normalized.message || "Some values need to be corrected.";
    case 429:
      return translate(currentLocale(), "errors.tooManyRequests");
    default:
      return normalized.status >= 500
        ? translate(currentLocale(), "errors.serverResultUnknown")
        : normalized.message;
  }
}
