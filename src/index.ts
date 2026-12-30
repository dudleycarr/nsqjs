export { Consumer } from './core/consumer.ts';
export type {
  ConsumerConfig,
  ConsumerHooks,
  ConsumerOptions,
  ConsumerStats,
  HandleOptions,
  HandlerContext,
  MessageHandler,
  MessagesOptions,
  StopOptions,
} from './core/consumer.ts';

export { Producer } from './core/producer.ts';
export type {
  ProducerConfig,
  ProducerFlushOptions,
  ProducerHooks,
  ProducerOptions,
  ProducerStopOptions,
} from './core/producer.ts';

export { ProducerPool } from './core/producer_pool.ts';
export type { ProducerPoolOptions, ProducerPoolPingOptions } from './core/producer_pool.ts';

export { Message, RequeueError } from './core/message.ts';
export type {
  JsonSchema,
  JsonValidator,
  MessageOptions,
  RequeueErrorOptions,
  StandardSchemaInput,
  StandardSchemaIssue,
  StandardSchemaOutput,
  StandardSchemaResult,
  StandardSchemaV1,
} from './core/message.ts';

export { defineTopic, isTopicDefinition } from './core/topic.ts';
export type { TopicDefinition } from './core/topic.ts';

export {
  NSQError,
  NSQConfigError,
  NSQProtocolError,
  NSQTimeoutError,
  NSQPoolError,
  isNSQError,
} from './core/errors.ts';
export type { NSQErrorCode, NSQErrorOptions, TimeoutPhase } from './core/errors.ts';

export { inspectAll, enableSignalInspection, INSPECT_GLOBAL_SYMBOL } from './core/inspect.ts';
export type {
  CompressionKind,
  ConnPhase,
  ConnectionSnapshot,
  ConsumerSnapshot,
  ProcessInspectionSnapshot,
  ProducerPoolSnapshot,
  ProducerSnapshot,
  SignalInspectionOptions,
} from './core/inspect.ts';

export { DIAGNOSTIC_CHANNELS, subscribeDiagnostics } from './core/diagnostics.ts';
export type {
  BackoffDiagnosticEvent,
  ConnDiagnosticEvent,
  ConsumeTraceContext,
  DiagnosticsSubscribers,
  PublishTraceContext,
  TracingChannelHandlers,
} from './core/diagnostics.ts';

export { queryLookupd, queryLookupds, buildLookupUrl } from './core/lookupd.ts';
export type { LookupdQueryOptions } from './core/lookupd.ts';

export {
  resolveConfig,
  validateConfig,
  createConsoleLogger,
  resolveAuthSecret,
  resolveTlsOptions,
} from './core/config.ts';
export type {
  AuthSecretProvider,
  BackoffStrategyOption,
  ConsumerConfigInput,
  DeflateLevel,
  Logger,
  LogLevel,
  NSQConfig,
  NSQConfigInput,
  ProducerConfigInput,
  RdyRedistributionStrategy,
  TlsConfigOption,
  TlsOptions,
  TlsOptionsProvider,
  TlsVersion,
} from './core/config.ts';

export { ExponentialStrategy, FullJitterStrategy } from './core/backoff.ts';
export type {
  BackoffStrategy,
  BackoffStrategyOptions,
  FullJitterStrategyOptions,
} from './core/backoff.ts';

export { isValidTopicName, isValidChannelName, FrameType, MAGIC_V2 } from './core/protocol.ts';
export type { BodyInput } from './core/commands.ts';
export type { DuplexSocket, StreamCodec, Transport } from './transport/interface.ts';
export { nodeTransport } from './transport/node.ts';
export { VERSION } from './core/version.ts';
