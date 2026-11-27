import { Schema } from "effect";

export const ExeptionFields = {
  cause: Schema.Defect(),
  message: Schema.optional(Schema.String),
  operation: Schema.optional(Schema.String),
};

export const ReasonTypeId = "~effect/pg/logical-replication/PgError" as const;
