export * as PgError from "./pg/index.js";

export {
  MissingRelation,
  RelationNotFound,
  UnexpectedEndOfMessage,
  UnknownMessage,
  UnknownReplicaIdentity,
  UnknownTupleDataMessage,
  UnknownTupleDataValueIdentifier,
} from "./parser.js";

export { ConnectionNotFound, UnexpectedCopyDataMessage } from "./replication.js";

export { ParseLsnError } from "./lsn.js";

import * as PgError from "./pg/index.js";

import type { UnexpectedCopyDataMessage } from "./replication.js";

import type {
  MissingRelation,
  UnexpectedEndOfMessage,
  UnknownMessage,
  UnknownReplicaIdentity,
  UnknownTupleDataMessage,
  UnknownTupleDataValueIdentifier,
} from "./parser.js";

export type StreamError = PgError.PgError | UnexpectedCopyDataMessage | UnexpectedEndOfMessage;

export type ParseError =
  | UnexpectedEndOfMessage
  | MissingRelation
  | UnknownReplicaIdentity
  | UnknownTupleDataMessage
  | UnknownTupleDataValueIdentifier
  | UnknownMessage;
