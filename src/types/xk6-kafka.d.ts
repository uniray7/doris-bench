/**
 * Type declarations for github.com/mostafa/xk6-kafka
 * Covers the Writer API used in the ingest benchmark.
 */
declare module 'k6/x/kafka' {
  export interface WriterConfig {
    /** Kafka broker addresses, e.g. ["localhost:9092"] */
    brokers: string[];
    /** Target topic name */
    topic: string;
    /** Auto-create topic if it does not exist (default: false) */
    autoCreateTopic?: boolean;
  }

  export interface KafkaMessage {
    /** Message key (string) */
    key?: string;
    /** Message value — pass JSON.stringify(obj) for plain JSON payloads */
    value: string;
  }

  export interface ProduceConfig {
    messages: KafkaMessage[];
  }

  export class Writer {
    constructor(config: WriterConfig);
    /** Produce a batch of messages synchronously. Returns an error or null. */
    produce(config: ProduceConfig): Error | null;
    /** Release the underlying connection. Call in teardown(). */
    close(): void;
  }
}
