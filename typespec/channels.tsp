using TypeSpec.Http;
using TypeSpec.OpenAPI;

namespace TelDrive;

enum ChannelHealth {
  unknownState: "unknown",
  healthy: "healthy",
  degraded: "degraded",
  unavailable: "unavailable",
}

model ChannelSummary {
  id: int64;
  name: string;
  selected: boolean;
  health: ChannelHealth;
  createdAt: utcDateTime;
}

/** How much of a channel is in use. The count can be five minutes old. */
model ChannelFill {
  /** Parts that count toward the limit: those of all files, also in the trash, and of open uploads. */
  usedParts: int64;

  /** Parts after which uploads leave the channel; 0 is no limit. */
  partLimit: int64;

  /** Whether the server makes a new channel by itself when the selected one is full. */
  autoCreate: boolean;
}

model ChannelListItem {
  ...ChannelSummary;
  ...ChannelFill;
}

model DiscoveredChannel {
  id: int64;
  name: string;
}
model ChannelSyncRequest {
  /** Only these discovered broadcast channels will be registered. Existing channels are retained. */
  channelIds: int64[];
}
model ChannelCreateRequest {
  /** Optional display name. Telegram may choose the final title. */
  @maxLength(120)
  name?: string;

  selected?: boolean = true;
}

model BotCreateRequest {
  /** Telegram bot tokens. Tokens are never returned by the API. */
  @minItems(1)
  @maxItems(200)
  tokens: string[];
}

/** Why a bot failed last. The stored error text can name accounts and channels and is not returned. */
enum BotFailureReason {
  /** Telegram no longer accepts the token, or it belongs to another account. */
  token_rejected,

  /** Telegram says that the account was deleted or banned. */
  account_deleted,

  /** Telegram answers that the account of the owner was deleted or banned. It says nothing about the bot. */
  owner_account,

  /** A setting of the bot at BotFather keeps it out of groups and channels. */
  groups_blocked,

  /** The bot was removed from a channel and may not come back by itself. */
  removed_from_channel,

  /** The bot is in the maximum number of channels. */
  too_many_channels,

  /** A channel has the maximum number of admins or bots. */
  too_many_admins,

  /** The account may not make the bot an admin of a channel. */
  admin_rights_missing,

  /** Telegram does not yet let this new sign-in change channel admins. */
  admin_change_too_early,

  /** A channel is private, deleted or unknown to the account. */
  channel_unavailable,

  /** Telegram asked to wait. */
  rate_limited,

  /** The Telegram sign-in used for the bot is no longer valid. */
  signed_out,

  /** Telegram could not be reached in time. */
  connection_failed,

  /** The database of the server did not answer. */
  database_failed,

  other,
}

/**
 * What the answer in lastFailureReason proves about the next step. A known reason without a proof
 * has no advice.
 */
enum BotAdvice {
  /** Telegram refuses for a while only: a flood wait, or a sign-in that is too new. */
  wait,

  /** The token is no longer valid: take the current one from BotFather and add it again. */
  new_token,

  /** BotFather has the setting that keeps the bot out of groups and channels. */
  allow_groups,

  /** The bot was deleted or banned. */
  remove,

  /** The reason is not known: the list of the channels shows where it failed. */
  check_channels,

  /** The reason is not known, and the run did not come as far as the channels. */
  try_again,
}

/** Why a bot is off. Only the server switches bots on and off. */
enum BotOffReason {
  /** It was never added to all channels, so it was never on. */
  not_set_up,

  /** It was on, and the server switched it off after an answer of Telegram. */
  switched_off,
}

enum BotChannelState {
  /** Telegram accepted the bot as an administrator. */
  administrator,

  /** Telegram refused the bot. */
  refused,

  /** Telegram says that the bot is not in the channel or was removed from it. */
  not_member,

  /** There was no answer about the bot, for example because of a flood wait or no connection. */
  failed,

  /** No run has tried this channel since the server keeps the results. */
  untried,
}

/** The result of the last try for one channel. */
model BotChannel {
  channelId: int64;
  channelName: string;
  state: BotChannelState;
  reason?: BotFailureReason;

  /** Telegram's name for the refusal, such as ADMINS_TOO_MUCH. */
  telegramError?: string;

  checkedAt?: utcDateTime;
}

model BotChannelList {
  items: BotChannel[];
}

model BotSummary {
  id: int64;
  username?: string;
  enabled: boolean;

  /** Set for a bot that is off. */
  offReason?: BotOffReason;

  createdAt: utcDateTime;

  /** Failures since the last success. */
  consecutiveFailures: int32;

  lastFailureReason?: BotFailureReason;

  /** Telegram's name for the last failure, such as FLOOD_WAIT. */
  telegramError?: string;

  /** Provisioning task that ended with this failure. Not set for a failure of a transfer. */
  failedJobId?: string;

  advice?: BotAdvice;

  /** End of the wait that Telegram asked for, if it named one. */
  adviceUntil?: utcDateTime;

  /** Last time the server tried to add the bot to channels. */
  lastTriedAt?: utcDateTime;

  /** Channels in which the last try failed. */
  failedChannels: int32;

  /** Provisioning task that is not finished. The other fields tell the last finished answer. */
  openJobId?: string;

  /** Next try of that task, if it waits for one. */
  nextTryAt?: utcDateTime;

  /** The bot takes no transfers before this time. Can be in the past. */
  retryAfter?: utcDateTime;

  /** Last successful upload with this bot. */
  lastUsedAt?: utcDateTime;
}

model BotCreateResponse {
  bots: BotSummary[];
  failedIndexes: int32[];

  /** First provisioning task, retained for older clients. Use jobIds for all tasks. */
  jobId?: string;

  /** Each saved bot has an independent provisioning task. */
  jobIds: string[];
}

model BotProvisionResponse {
  jobId: string;
}

model BotBulkProvisionResponse {
  jobIds: string[];
}

@tag("Channels")
@route("/v1/channels")
@useAuth(TelDriveAuth)
namespace Channels {
  @get
  @operationId("listChannels")
  op list(...CursorQuery):
    | JsonResponse<200, CursorPage<ChannelListItem>>
    | ErrorResponse<401>;

  /** List manageable broadcast channels, excluding known closing/deleted physical channels. Discovery is only a hint. */
  @get
  @route("/discover")
  @operationId("discoverChannels")
  op discover():
    | JsonResponse<200, DiscoveredChannel[]>
    | ErrorResponse<401>
    | ErrorResponse<429>;

  /** Register chosen manageable channels atomically. A blocked physical ID rejects the entire set with 409/conflict. */
  @post
  @route("/sync")
  @operationId("syncChannels")
  op sync(...IdempotencyHeader, @body body: ChannelSyncRequest):
    | JsonResponse<200, ChannelSummary[]>
    | ErrorResponse<401>
    | ErrorResponse<404>
    | ErrorResponse<409>
    | ErrorResponse<413>
    | ErrorResponse<422>
    | ErrorResponse<429>;
  @post
  @operationId("createChannel")
  op create(...IdempotencyHeader, @body body: ChannelCreateRequest):
    | JsonResponse<201, ChannelSummary>
    | ErrorResponse<401>
    | ErrorResponse<409>
    | ErrorResponse<413>
    | ErrorResponse<422>
    | ErrorResponse<429>;

  @post
  @route("/{channelId}/select")
  @operationId("selectChannel")
  op select(@path channelId: int64):
    | JsonResponse<200, ChannelSummary>
    | ErrorResponse<401>
    | ErrorResponse<404>
    | ErrorResponse<409>;

  /**
   * Explicitly delete an owned channel only when all owners' selections, references
   * and nondeleted remote-write receipts, including inflight reservations, permit it.
   * Failed or ambiguous deletion leaves the physical channel closed to new writes.
   * Admission/selection/deletion refusal uses ordinary 409/conflict, not parent loss.
   * Refused with 409/workers_held while a restored database holds its workers.
   */
  @delete
  @route("/{channelId}")
  @operationId("deleteChannel")
  op delete(@path channelId: int64):
    | EmptyResponse<204>
    | ErrorResponse<401>
    | ErrorResponse<404>
    | ErrorResponse<409>;
}

@tag("Bots")
@route("/v1/bots")
@useAuth(BearerOrCookieAuth)
namespace Bots {
  @get
  @operationId("listBots")
  op list(...CursorQuery):
    | JsonResponse<200, CursorPage<BotSummary>>
    | ErrorResponse<401>;

  @post
  @operationId("createBots")
  op create(...IdempotencyHeader, @body body: BotCreateRequest):
    | JsonResponse<200, BotCreateResponse>
    | ErrorResponse<400>
    | ErrorResponse<401>
    | ErrorResponse<413>
    | ErrorResponse<422>
    | ErrorResponse<429>;
  /** Re-verify all saved bots, with one independent task per bot. */
  @post
  @route("/provision")
  @operationId("provisionBots")
  op provisionAll(...IdempotencyHeader):
    | JsonResponse<202, BotBulkProvisionResponse>
    | ErrorResponse<401>
    | ErrorResponse<422>
    | ErrorResponse<429>;

  /** What the last run found out about each registered channel. Reads the database only. */
  @get
  @route("/{botId}/channels")
  @operationId("listBotChannels")
  op channels(@path botId: int64):
    | JsonResponse<200, BotChannelList>
    | ErrorResponse<401>
    | ErrorResponse<404>;

  /** Re-verify a saved bot and repair its access to the user's registered channels. */
  @post
  @route("/{botId}/provision")
  @operationId("provisionBot")
  op provision(@path botId: int64, ...IdempotencyHeader):
    | JsonResponse<202, BotProvisionResponse>
    | ErrorResponse<401>
    | ErrorResponse<404>
    | ErrorResponse<422>
    | ErrorResponse<429>;

  @delete
  @route("/{botId}")
  @operationId("deleteBot")
  op delete(@path botId: int64):
    | EmptyResponse<204>
    | ErrorResponse<401>
    | ErrorResponse<404>
    | ErrorResponse<409>;
}
