import { Schema } from "effect";
import { ExeptionFields, ReasonTypeId } from "./common.js";

export class OperatorIntervention extends Schema.TaggedError<OperatorIntervention>(
  "effect/pg/logical-replication/OperatorIntervention",
)("OperatorIntervention", ExeptionFields) {
  static code = "57000";

  readonly [ReasonTypeId] = ReasonTypeId;

  get isRetryable(): boolean {
    return true;
  }
}

export class AdminShutdown extends Schema.TaggedError<AdminShutdown>(
  "effect/pg/logical-replication/AdminShutdown",
)("AdminShutdown", ExeptionFields) {
  static code = "57P01";

  readonly [ReasonTypeId] = ReasonTypeId;

  get isRetryable(): boolean {
    return true;
  }
}

export class CrashShutdown extends Schema.TaggedError<CrashShutdown>(
  "effect/pg/logical-replication/CrashShutdown",
)("CrashShutdown", ExeptionFields) {
  static code = "57P02";

  readonly [ReasonTypeId] = ReasonTypeId;

  get isRetryable(): boolean {
    return true;
  }
}

export class CannotConnectNow extends Schema.TaggedError<CannotConnectNow>(
  "effect/pg/logical-replication/CannotConnectNow",
)("CannotConnectNow", ExeptionFields) {
  static code = "57P03";

  readonly [ReasonTypeId] = ReasonTypeId;

  get isRetryable(): boolean {
    return true;
  }
}

export type ClassOperatorIntervention =
  | OperatorIntervention
  | AdminShutdown
  | CrashShutdown
  | CannotConnectNow;
