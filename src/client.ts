import { Config, Context, Effect, Layer, Option, Predicate, Record, Redacted } from "effect";
import { PgClientConfig } from "@effect/sql-pg/PgClient";

import {
  Client as PgClient,
  ClientConfig,
  QueryArrayConfig,
  QueryArrayResult,
  QueryConfig,
  QueryConfigValues,
  QueryResult,
  QueryResultRow,
} from "pg";

import { PgError } from "./errors/index.js";

export interface ReplicationClientConfig extends ClientConfig {
  replication: "database";
}

export interface Query {
  <R extends unknown[] = unknown[], I = unknown[]>(
    queryConfig: QueryArrayConfig<I>,
    values?: QueryConfigValues<I>,
  ): Effect.Effect<QueryArrayResult<R>, PgError.PgError>;
  <R extends QueryResultRow = Record<string, unknown>, I = unknown[]>(
    queryConfig: QueryConfig<I>,
  ): Effect.Effect<QueryResult<R>, PgError.PgError>;
  <R extends QueryResultRow = any, I = any[]>(
    queryTextOrConfig: string | QueryConfig<I>,
    values?: QueryConfigValues<I>,
  ): Effect.Effect<QueryResult<R>, PgError.PgError>;
}

const queryText = (textOrConfig: string | QueryConfig<unknown[]>): string =>
  Predicate.isString(textOrConfig) ? textOrConfig : textOrConfig.text;

export const make = Effect.fnUntraced(function* (options: PgClientConfig) {
  yield* Effect.logDebug("creating client").pipe(
    Effect.annotateLogs({
      host: options.host,
      port: options.port,
      database: options.database,
      username: options.username,
      applicationName: options.applicationName ?? "effect/pg/logical-replication",
      ssl: Predicate.isNotUndefined(options.ssl),
      fromUrl: Predicate.isNotUndefined(options.url),
    }),
  );

  const password = Effect.isEffect(options.password) ? yield* options.password : options.password;

  const client = yield* Effect.acquireRelease(
    Effect.try({
      try: () =>
        new PgClient({
          ...(Predicate.isNotUndefined(options.url) && {
            connectionString: Redacted.value(options.url),
          }),
          user: options.username,
          host: options.host,
          database: options.database,
          ...(Predicate.isNotUndefined(password) && { password: Redacted.value(password) }),
          ssl: options.ssl,
          port: options.port,
          application_name: options.applicationName ?? "effect/pg/logical-replication",
          types: options.types,
          replication: "database",
        } as ReplicationClientConfig),
      catch: (cause) => PgError.classify(cause, "PgClient: Failed to create client", "create"),
    }).pipe(
      Effect.tap(() => Effect.logDebug("client created")),
      Effect.tapCause((cause) => Effect.logError("failed to create client", cause)),
    ),
    (client) =>
      Effect.gen(function* () {
        yield* Effect.logDebug("closing client");

        const maybeClosed = yield* Effect.promise(() => client.end()).pipe(
          Effect.timeoutOption(1000),
        );

        yield* Option.match(maybeClosed, {
          onSome: () => Effect.logDebug("client closed"),
          onNone: () => Effect.logWarning("client close timed out"),
        });
      }),
    { interruptible: true },
  );

  const query = Effect.fn("Client.query")(function* (
    textOrConfig: string | QueryConfig<unknown[]>,
    values?: QueryConfigValues<unknown[]>,
  ) {
    const text = queryText(textOrConfig);

    yield* Effect.logTrace("query").pipe(
      Effect.annotateLogs({
        text,
        ...(Predicate.isNotUndefined(values) && { values }),
      }),
    );

    return yield* Effect.tryPromise({
      try: () => client.query(textOrConfig, values),
      catch: (cause) => PgError.classify(cause, "PgClient: query failed", "query"),
    }).pipe(
      Effect.tap(() => Effect.logTrace("query completed")),
      Effect.tapCause((cause) => Effect.logError("query failed", cause)),
      Effect.annotateLogs({ text }),
    );
  }) as Query;

  return {
    connect: Effect.fn("Client.connect")(function* () {
      yield* Effect.logDebug("connecting");

      return yield* Effect.tryPromise({
        try: () => client.connect(),
        catch: (cause) => PgError.classify(cause, "PgClient: Failed to connect", "connect"),
      }).pipe(
        Effect.tap(() => Effect.logDebug("connected")),
        Effect.tapCause((cause) => Effect.logError("connect failed", cause)),
      );
    }),
    query,
  };
});

export class Client extends Context.Service<
  Client,
  {
    readonly connect: () => Effect.Effect<PgClient, PgError.PgError>;
    readonly query: Query;
  }
>()("Client") {}

export const layer = (options: PgClientConfig) => Layer.effect(Client, make(options));

export const layerFromConfig = (
  overrides?: Partial<PgClientConfig>,
): Layer.Layer<Client, PgError.PgError> =>
  Effect.gen(function* () {
    const config = yield* Config.all({
      host: Config.NonEmptyString("PGHOST"),
      port: Config.Port("PGPORT"),
      username: Config.NonEmptyString("PGUSER"),
      password: Config.Redacted("PGPASSWORD"),
      database: Config.NonEmptyString("PGDATABASE"),
    });

    return layer({
      host: config.host,
      port: config.port,
      username: config.username,
      password: config.password,
      database: config.database,
      ...overrides,
    } as PgClientConfig);
  }).pipe(Effect.orDie, Layer.unwrap);
