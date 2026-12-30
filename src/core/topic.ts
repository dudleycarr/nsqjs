import { assertValidTopic, encodeJsonPayload } from './commands.ts';
import { NSQConfigError, NSQError } from './errors.ts';
import {
  isStandardSchema,
  runJsonSchema,
  type JsonSchema,
  type JsonValidator,
  type StandardSchemaInput,
  type StandardSchemaOutput,
  type StandardSchemaV1,
} from './message.ts';

/**
 * Strongly-typed NSQ topic descriptor binding a validated topic name to a
 * Standard Schema v1 validator (Zod, Valibot, ArkType, etc.) or custom validator.
 *
 * Pass a `TopicDefinition` to `Producer.publishJson()`, `ProducerPool.publishJson()`,
 * `publishMultiJson()`, `publishDeferredJson()`, and `new Consumer(topic, channel)`
 * for end-to-end compile-time + runtime type safety.
 */
export interface TopicDefinition<Input = unknown, Output = Input> {
  readonly name: string;
  readonly schema: JsonSchema<Input, Output>;
}

function isValidTopicSchema(value: unknown): value is JsonSchema {
  return isStandardSchema(value) || typeof value === 'function';
}

/**
 * Define a typed NSQ topic binding a validated topic name to a Standard Schema v1
 * or custom validator function.
 *
 * @example
 * ```ts
 * export const OrdersCreated = defineTopic('orders.created', OrderCreatedSchema);
 * await pool.publishJson(OrdersCreated, { orderId: 'ord_1', amountCents: 1999 });
 * const consumer = new Consumer(OrdersCreated, 'billing', { maxInFlight: 20 });
 * consumer.handle(async (msg) => {
 *   const order = msg.json(); // validated + typed automatically!
 * });
 * ```
 *
 * @throws `NSQError` (`ERR_NSQ_VALIDATION`) if `name` is not a valid NSQ topic name.
 * @throws `NSQConfigError` (`ERR_NSQ_CONFIG`) if `schema` is not a Standard Schema or validator function.
 */
export function defineTopic<S extends StandardSchemaV1>(
  name: string,
  schema: S,
): TopicDefinition<StandardSchemaInput<S>, StandardSchemaOutput<S>>;
export function defineTopic<T>(name: string, validator: JsonValidator<T>): TopicDefinition<T, T>;
export function defineTopic(name: string, schema: JsonSchema): TopicDefinition {
  assertValidTopic(name);
  if (!isValidTopicSchema(schema)) {
    throw new NSQConfigError(
      'Invalid topic schema: expected a Standard Schema v1 object or validator function',
      { field: 'schema' },
    );
  }
  return Object.freeze({ name, schema });
}

/** Type guard checking whether `value` is a {@link TopicDefinition}. */
export function isTopicDefinition(value: unknown): value is TopicDefinition {
  return (
    typeof value === 'object' &&
    value !== null &&
    typeof (value as { name?: unknown }).name === 'string' &&
    'schema' in value &&
    isValidTopicSchema((value as { schema?: unknown }).schema)
  );
}

/** @internal Validate (when typed) and JSON-serialize a single outbound message payload. */
export function prepareTopicJson(
  topic: string | TopicDefinition,
  value: unknown,
  address?: string,
): { topicName: string; body: string } {
  if (isTopicDefinition(topic)) {
    runJsonSchema(
      value,
      topic.schema,
      'ERR_NSQ_VALIDATION',
      `outbound topic "${topic.name}"`,
      address,
    );
    return { topicName: topic.name, body: encodeJsonPayload(value, address) };
  }
  return { topicName: topic, body: encodeJsonPayload(value, address) };
}

/** @internal Validate (when typed) and JSON-serialize a batch of outbound message payloads. */
export function prepareTopicJsonBatch(
  topic: string | TopicDefinition,
  values: readonly unknown[],
  address?: string,
): { topicName: string; bodies: string[] } {
  if (values.length === 0) {
    throw new NSQError(
      'ERR_NSQ_VALIDATION',
      'publishMultiJson requires at least one message payload',
      address !== undefined ? { address } : {},
    );
  }
  const typed = isTopicDefinition(topic) ? topic : undefined;
  const topicName = typed ? typed.name : (topic as string);
  const bodies = new Array<string>(values.length);
  for (let i = 0; i < values.length; i++) {
    const val = values[i];
    if (typed) {
      runJsonSchema(
        val,
        typed.schema,
        'ERR_NSQ_VALIDATION',
        `outbound topic "${typed.name}"[${i}]`,
        address,
      );
    }
    bodies[i] = encodeJsonPayload(val, address);
  }
  return { topicName, bodies };
}
