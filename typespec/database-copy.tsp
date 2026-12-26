using TypeSpec.Http;
using TypeSpec.OpenAPI;

namespace TelDrive;

model DatabaseCopySettings {
  /** Off until the owner turns it on. */
  enabled: boolean;

  /** Time of the daily copy, in minutes after midnight UTC. */
  minuteOfDay: int32;

  host: string;
  port: int32;
  username: string;
  folder: string;

  /** The password itself is never returned. */
  passwordSet: boolean;

  /** For ~/.ssh/authorized_keys on the other machine. */
  publicKey: string;

  /** Key type and SHA-256 of the trusted host key. */
  hostKeyFingerprint?: string;

  /** Last good test of these settings. Without one the copy cannot be turned on. */
  testedAt?: utcDateTime;
}

model DatabaseCopySettingsUpdate {
  enabled: boolean;

  @minValue(0)
  @maxValue(1439)
  minuteOfDay: int32;

  /** Name or address, without a scheme and a port. */
  @maxLength(253)
  host: string;

  @minValue(1)
  @maxValue(65535)
  port: int32;

  @maxLength(255)
  username: string;

  /** Folder on the other machine. It must exist. */
  @maxLength(4096)
  folder: string;

  /** Password of the copies, at least 12 characters. Left out or empty, the stored one stays. */
  @maxLength(1024)
  password?: string;
}

enum DatabaseCopyState {
  running,
  succeeded,
  failed,
}

model DatabaseCopyRun {
  id: Uuid;
  scheduled: boolean;
  state: DatabaseCopyState;
  startedAt: utcDateTime;
  finishedAt?: utcDateTime;
  fileName: string;
  sizeBytes?: int64;
  rows?: int64;

  /** Stable name of the failure. */
  errorCode?: string;

  /** Technical detail in English. */
  errorMessage?: string;

  /** Sent so far. Only of a running copy. */
  sentBytes?: int64;

  /** Read back and checked so far. Only of a running copy. */
  checkedBytes?: int64;
}

model DatabaseCopyHold {
  copiedAt: utcDateTime;
  restoredAt: utcDateTime;
}

model DatabaseCopyStatus {
  settings: DatabaseCopySettings;

  /** The last copies, newest first. */
  runs: DatabaseCopyRun[];

  lastGood?: DatabaseCopyRun;

  /** This database was restored from a copy, and its background workers are still off. */
  hold?: DatabaseCopyHold;

  /** How many copies stay on the other machine. */
  keptCopies: int32;
}

model DatabaseCopyTestRequest {
  /** Fingerprint of the first test, after the owner has compared it. It makes this host key the trusted one. */
  @maxLength(200)
  trustFingerprint?: string;
}

model DatabaseCopyTestResult {
  succeeded: boolean;

  /** The host key is stored, and the copy can be turned on. */
  trusted: boolean;

  /** Host key that the other machine shows. */
  hostKeyFingerprint?: string;

  /** Free space of the other machine, if it tells it. */
  freeBytes?: int64;

  /** Stable name of the failure. */
  errorCode?: string;

  /** Technical detail in English. */
  errorMessage?: string;
}

model DatabaseCopyFile {
  @statusCode
  statusCode: 200;

  @header("Content-Disposition")
  contentDisposition: string;

  @header("Cache-Control")
  cacheControl: string;

  @body
  body: bytes;
}

/**
 * The encrypted copy of the whole database, with the data of all users and the keys of the server.
 * Only the owner of the installation may use these operations, and only with the session of a browser.
 */
@tag("Database copy")
@route("/v1/database-copy")
@useAuth(CookieAuth)
namespace DatabaseCopy {
  /** Settings, last copies and state. Neither the password nor the private key is returned. */
  @get
  @operationId("getDatabaseCopy")
  op get():
    | JsonResponse<200, DatabaseCopyStatus>
    | ErrorResponse<401>
    | ErrorResponse<403>;

  /** Replace the settings. The copy can be turned on only after a good test of the same machine, user and folder. */
  @put
  @operationId("updateDatabaseCopy")
  op update(@body body: DatabaseCopySettingsUpdate):
    | JsonResponse<200, DatabaseCopySettings>
    | ErrorResponse<401>
    | ErrorResponse<403>
    | ErrorResponse<409>
    | ErrorResponse<413>
    | ErrorResponse<422>;

  /** Log in to the other machine with the stored settings and write, read and remove a small file. */
  @post
  @route("/test")
  @operationId("testDatabaseCopy")
  op test(@body body: DatabaseCopyTestRequest):
    | JsonResponse<200, DatabaseCopyTestResult>
    | ErrorResponse<401>
    | ErrorResponse<403>
    | ErrorResponse<409>
    | ErrorResponse<413>;

  /** Forget the trusted host key, for a machine that was set up anew. This turns the copy off. */
  @delete
  @route("/host-key")
  @operationId("forgetDatabaseCopyHostKey")
  op forgetHostKey():
    | EmptyResponse<204>
    | ErrorResponse<401>
    | ErrorResponse<403>;

  /** Start a copy to the other machine now. */
  @post
  @route("/runs")
  @operationId("startDatabaseCopy")
  op start():
    | JsonResponse<202, DatabaseCopyRun>
    | ErrorResponse<401>
    | ErrorResponse<403>
    | ErrorResponse<409>;

  /** Make a copy and stream it to the browser. A broken transfer is not a usable copy. */
  @get
  @route("/download")
  @operationId("downloadDatabaseCopy")
  op download(
    /** Set by browsers. A request from another site is refused. */
    @header("Sec-Fetch-Site") secFetchSite?: string,
  ):
    | DatabaseCopyFile
    | ErrorResponse<401>
    | ErrorResponse<403>
    | ErrorResponse<409>;
}
