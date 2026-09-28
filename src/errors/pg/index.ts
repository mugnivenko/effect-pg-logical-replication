import { Match, Option, Predicate, Schema } from "effect";

import {
  ClassConnectionException,
  ConnectionDoesNotExist,
  ConnectionException,
  ConnectionFailure,
  ConnectionTerminated,
  ConnectionTerminatedUnexpectedly,
  ProtocolViolation,
} from "./connection.js";
import {
  ClassObjectNotInPrerequisiteState,
  ObjectInUse,
  ObjectNotInPrerequisiteState,
} from "./object-state.js";
import {
  AdminShutdown,
  CannotConnectNow,
  ClassOperatorIntervention,
  CrashShutdown,
  OperatorIntervention,
} from "./operator-intervention.js";
import { DatabaseError } from "pg";
import { ExeptionFields, ReasonTypeId } from "./common.js";



export class UnknownError extends Schema.TaggedError<UnknownError>(
  "effect/pg/logical-replication/UnknownError",
)("UnknownError", ExeptionFields) {

  readonly [ReasonTypeId] = ReasonTypeId

  get isRetryable(): boolean {
    return false
  }
}

export type PgError =
  | UnknownError
  | ClassConnectionException
  | ClassObjectNotInPrerequisiteState
  | ClassOperatorIntervention;

function isDatabaseError(err: unknown): err is DatabaseError {
  return Predicate.hasProperty(err, "message") && Predicate.hasProperty(err, "code");
}

export function classify(cause: unknown, message?: string, operation?: string): PgError {
  const props = { cause, message, operation };

  if (isDatabaseError(cause)) {
    const err = Match.value(cause.code).pipe(
      Match.when(ConnectionException.code, () => new ConnectionException(props)),
      Match.when(ConnectionDoesNotExist.code, () => new ConnectionDoesNotExist(props)),
      Match.when(ConnectionFailure.code, () => new ConnectionFailure(props)),
      Match.when(ProtocolViolation.code, () => new ProtocolViolation(props)),
      Match.when(
        ObjectNotInPrerequisiteState.code,
        () => new ObjectNotInPrerequisiteState(props),
      ),
      Match.when(ObjectInUse.code, () => new ObjectInUse(props)),
      Match.when(OperatorIntervention.code, () => new OperatorIntervention(props)),
      Match.when(AdminShutdown.code, () => new AdminShutdown(props)),
      Match.when(CrashShutdown.code, () => new CrashShutdown(props)),
      Match.when(CannotConnectNow.code, () => new CannotConnectNow(props)),
      Match.option,
    );

    if (Option.isSome(err)) {
      return err.value;
    }
  }

  if (Error.isError(cause)) {
    const err = Match.value(cause.message).pipe(
      Match.when("Connection terminated", () => new ConnectionTerminated(props)),
      Match.when(
        "Connection terminated unexpectedly",
        () => new ConnectionTerminatedUnexpectedly(props),
      ),
      Match.option,
    );

    if (Option.isSome(err)) {
      return err.value;
    }
  }

  return new UnknownError(props);
}
