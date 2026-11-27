import { Result } from "effect";
import { PgTypes } from "@effect/sql-pg";

import { Lsn } from "../../src/index.js";

const PG_LSN_OID = 3220;
const BINARY = 1;

const decodeInt8 = (bytes: Uint8Array) =>
  Result.map(PgTypes.decode(bytes, PgTypes.OID.int8, BINARY), (value) => value as bigint);

const encodeInt8 = (value: bigint) => PgTypes.encode(value, PgTypes.OID.int8);

const int8Codec: PgTypes.Codec<string> = {
  decode: (bytes) => Result.map(decodeInt8(bytes), String),
  encode: (value) => encodeInt8(BigInt(value)),
};

const lsnCodec: PgTypes.Codec<Lsn.Lsn> = {
  decode: (bytes) => Result.map(decodeInt8(bytes), (value) => Lsn.make(BigInt.asUintN(64, value))),
  encode: (lsn) => encodeInt8(BigInt.asIntN(64, Lsn.toBigint(lsn))),
};

export const makeTextRegistry = () => {
  const registry = PgTypes.makeRegistry();
  registry.register(PgTypes.OID.int8, int8Codec);
  registry.register(PG_LSN_OID, lsnCodec);
  return registry;
};
