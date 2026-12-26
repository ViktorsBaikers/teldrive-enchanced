using TypeSpec.Http;
using TypeSpec.OpenAPI;

namespace TelDrive;

/**
 * 16 bytes in lower hex. It stays the same after a restart of the program, so that the next report
 * replaces the last one.
 */
@pattern("^[0-9a-f]{32}$")
scalar ClientId extends string;

/** A file that a client holds in its cache until the upload. */
model WaitingFile {
  /** From the root of the drive. */
  @maxLength(8192)
  path: string;

  @minValue(0)
  size: int64;

  /** Time from the report to the upload. */
  @minValue(0)
  dueInSeconds: int64;

  @minValue(0)
  tries: int64;

  uploading: boolean;

  /** Why the file is not uploaded. */
  @maxLength(8192)
  held?: string;
}

model ClientStatus {
  /** Name and version. */
  @maxLength(255)
  program: string;

  /** Name of the computer. */
  @maxLength(255)
  host: string;

  /** Size of the disk with the cache. It is not known if this and cacheFreeBytes are 0. */
  @minValue(0)
  cacheTotalBytes: int64;

  @minValue(0)
  cacheFreeBytes: int64;

  @minValue(0)
  cacheUsedBytes: int64;

  /** All waiting files, also those that are not in files. */
  @minValue(0)
  waitingFiles: int64;

  @minValue(0)
  waitingBytes: int64;

  @maxItems(500)
  files: WaitingFile[];
}

/** A request for the content of a file. A program can read one file with several of them. */
model NowStream {
  fileId: Uuid;
  name: string;
  parentId?: Uuid;

  /** Missing if the folder is gone. */
  parentPath?: string;

  size: int64;

  /** Place in the file up to which this request has read. */
  position: int64;

  /** Average of the last seconds. */
  bytesPerSecond: int64;

  startedAt: utcDateTime;

  /** From the User-Agent header. */
  program?: string;

  /** Set while the request has waited for content from Telegram for two seconds or more. */
  waitingSince?: utcDateTime;
}

model NowUpload {
  uploadId: Uuid;
  name: string;
  parentId?: Uuid;

  /** Missing if the folder is gone. */
  parentPath?: string;

  /** Bytes of the parts that Telegram has. */
  storedBytes: int64;

  /** Missing if the client did not tell it. */
  size?: int64;

  startedAt: utcDateTime;

  /** Whether a part is on its way. */
  active: boolean;

  /** When the last part arrived, or the start if none has. Missing while the upload is active. */
  idleSince?: utcDateTime;
}

model NowClient {
  id: ClientId;
  reportedAt: utcDateTime;

  /** Whether reports have stopped: the last one is older than 90 seconds. */
  silent: boolean;

  status: ClientStatus;
}

model NowBots {
  working: int32;

  /** Bots that have to wait, mostly because Telegram told them to. */
  waiting: int32;

  disabled: int32;
}

/** The channel that takes the uploads. */
model NowChannel {
  id: int64;
  name: string;

  /** Missing until its parts are counted, which can take a moment after the start of the server. */
  fill?: ChannelFill;
}

model Now {
  /** Time of the server, for the age of the other times. */
  at: utcDateTime;

  /** Oldest first. */
  streams: NowStream[];

  /** Those that move first, then those that got a part last. At most 200. */
  uploads: NowUpload[];

  /** All open uploads. */
  uploadsTotal: int64;

  clients: NowClient[];
  bots: NowBots;
  channel?: NowChannel;
}

@tag("Now")
@route("/v1/clients")
@useAuth(TelDriveAuth)
namespace Clients {
  /**
   * Tell what waits in the cache of a mount, for the page of its owner. The server keeps the last report
   * of each client in memory for an hour, of at most 16 clients of a user.
   */
  @put
  @route("/{clientId}/status")
  @operationId("putClientStatus")
  op putStatus(@path clientId: ClientId, @body body: ClientStatus):
    | EmptyResponse<204>
    | ErrorResponse<400>
    | ErrorResponse<401>
    | ErrorResponse<413>;
}

@tag("Now")
@route("/v1/now")
@useAuth(TelDriveAuth)
namespace NowPage {
  /** What goes on right now: reads, uploads, waiting files of the clients, bots and the upload channel. */
  @get
  @operationId("getNow")
  op get(): JsonResponse<200, Now> | ErrorResponse<401>;
}
