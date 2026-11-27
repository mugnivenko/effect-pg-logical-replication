import { Schema } from "effect";
import { ExeptionFields, ReasonTypeId } from "./common.js";

export class ConnectionException extends Schema.TaggedError<ConnectionException>(
  "effect/pg/logical-replication/ConnectionException",
)("ConnectionException", ExeptionFields) {
  static code = "08000";

  readonly [ReasonTypeId] = ReasonTypeId;

  get isRetryable(): boolean {
    return true;
  }
}

export class ConnectionDoesNotExist extends Schema.TaggedError<ConnectionDoesNotExist>(
  "effect/pg/logical-replication/ConnectionDoesNotExist",
)("ConnectionDoesNotExist", ExeptionFields) {
  static code = "08003";

  readonly [ReasonTypeId] = ReasonTypeId;

  get isRetryable(): boolean {
    return true;
  }
}

export class ConnectionFailure extends Schema.TaggedError<ConnectionFailure>(
  "effect/pg/logical-replication/ConnectionFailure",
)("ConnectionFailure", ExeptionFields) {
  static code = "08006";

  readonly [ReasonTypeId] = ReasonTypeId;

  get isRetryable(): boolean {
    return true;
  }
}

export class ConnectionTerminated extends Schema.TaggedError<ConnectionTerminated>(
  "effect/pg/logical-replication/ConnectionTerminated",
)("ConnectionTerminated", ExeptionFields) {
  readonly [ReasonTypeId] = ReasonTypeId;

  get isRetryable(): boolean {
    return true;
  }
}

export class ConnectionTerminatedUnexpectedly extends Schema.TaggedError<ConnectionTerminatedUnexpectedly>(
  "effect/pg/logical-replication/ConnectionTerminatedUnexpectedly",
)("ConnectionTerminatedUnexpectedly", ExeptionFields) {
  readonly [ReasonTypeId] = ReasonTypeId;

  get isRetryable(): boolean {
    return true;
  }
}

export class ProtocolViolation extends Schema.TaggedError<ProtocolViolation>(
  "effect/pg/logical-replication/ProtocolViolation",
)("ProtocolViolation", ExeptionFields) {
  static code = "08P01";

  readonly [ReasonTypeId] = ReasonTypeId;

  get isRetryable(): boolean {
    return false;
  }
}

export type ClassConnectionException =
  | ConnectionException
  | ProtocolViolation
  | ConnectionFailure
  | ConnectionTerminated
  | ConnectionTerminatedUnexpectedly
  | ConnectionDoesNotExist;
