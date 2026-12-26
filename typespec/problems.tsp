using TypeSpec.Http;
using TypeSpec.OpenAPI;

namespace TelDrive;

enum ProblemSource {
  task,
  file,
  upload,
  bot,
  channel,
  login,

  /** The copy of the database, for the owner of the installation only. */
  copy,

  /** A program that reports what waits in its cache. */
  client,

  /** Warnings and errors of the server log. They are kept in memory only. */
  server,
}

enum ProblemSeverity {
  warning,
  error,
}

/** All occurrences of one fault. The other fields are those of the last occurrence. */
model Problem {
  /** The same fault keeps its ID. */
  id: string;

  source: ProblemSource;
  severity: ProblemSeverity;

  /** Stable name of what happened, for the server log the name of the event. */
  event: string;

  count: int64;
  firstAt: utcDateTime;
  lastAt: utcDateTime;

  /** Name of the file, upload, bot, channel or computer, for the server log only if it belongs to the user. */
  subject?: string;

  /** Stable name of the cause. */
  reason?: string;

  /** Error code of the API. */
  code?: string;

  /** Telegram's name for the error, such as FLOOD_WAIT. */
  telegramError?: string;

  /** HTTP status of the answer of the server. */
  status?: int32;

  /** Error code of PostgreSQL, such as 42P01. */
  sqlState?: string;

  /** API operation that failed. */
  operation?: string;

  /** Kind of the task or of the Telegram request, or the step at which a part of an upload failed. */
  kind?: string;

  advice?: BotAdvice;

  /** End of a wait or of a login, or the next try of a task. */
  until?: utcDateTime;

  /** Task that runs a bot again. The other fields tell the last finished answer. */
  openJobId?: string;

  /** Next try of that task, if it waits for one. */
  nextTryAt?: utcDateTime;

  requestId?: string;
  jobId?: string;
  botId?: int64;
  channelId?: int64;
  fileId?: Uuid;
  uploadId?: Uuid;
}

model ProblemList {
  /** Newest first. */
  items: Problem[];

  /** All problems, also those beyond the limit. */
  total: int32;

  checkedAt: utcDateTime;

  /** Problems of the server log are known from this time on: the start of the server. */
  logSince: utcDateTime;
}

@tag("Problems")
@route("/v1/problems")
@useAuth(BearerOrCookieAuth)
namespace Problems {
  /**
   * What went wrong with the files, uploads, tasks, bots, channels and the login of the user.
   * Lines of the server log that concern no single user go to administrators only.
   */
  @get
  @operationId("listProblems")
  op list(@query @minValue(1) @maxValue(500) limit?: int32 = 200):
    | JsonResponse<200, ProblemList>
    | ErrorResponse<401>;
}
