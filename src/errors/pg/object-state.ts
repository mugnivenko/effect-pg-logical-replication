import { Schema } from "effect";
import { ExeptionFields, ReasonTypeId } from "./common.js";

export class ObjectNotInPrerequisiteState extends Schema.TaggedError<ObjectNotInPrerequisiteState>(
  "effect/pg/logical-replication/ObjectNotInPrerequisiteState",
)("ObjectNotInPrerequisiteState", ExeptionFields) {
  static code = "55000";

  readonly [ReasonTypeId] = ReasonTypeId;

  get isRetryable(): boolean {
    return false;
  }
}

export class ObjectInUse extends Schema.TaggedError<ObjectInUse>(
  "effect/pg/logical-replication/ObjectInUse",
)("ObjectInUse", ExeptionFields) {
  static code = "55006";

  readonly [ReasonTypeId] = ReasonTypeId;

  get isRetryable(): boolean {
    return true;
  }
}

export type ClassObjectNotInPrerequisiteState = ObjectNotInPrerequisiteState | ObjectInUse;
