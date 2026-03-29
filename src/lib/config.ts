import encoding from 'k6/encoding';

// __ENV values are always strings; use || for defaults so both undefined and
// empty-string fall through to the default value.
const e = __ENV;

const feHost       = e.DORIS_FE_HOST     || 'localhost';
const feHttpPort   = parseInt(e.DORIS_FE_HTTP_PORT || '8030');
const dorisUser    = e.DORIS_USER        || 'root';
const dorisPassword = e.DORIS_PASSWORD   || '';

export interface BenchConfig {
  doris: {
    /** Base URL of the Doris FE HTTP port, e.g. "http://localhost:8030" */
    baseUrl: string;
    db: string;
    /** Pre-computed Basic auth header value */
    authHeader: string;
  };
  kafka: {
    brokers: string[];
    topic: string;
  };
  ingest: {
    vus: number;
    duration: string;
    /** Number of Kafka messages produced per K6 iteration */
    batchSize: number;
    /** Size of the user_id pool — must match the seeded bench_users count */
    userPoolSize: number;
  };
  query: {
    vusPoint: number;
    vusAggregate: number;
    vusJoin: number;
    duration: string;
  };
}

export const CONFIG: BenchConfig = {
  doris: {
    baseUrl:    `http://${feHost}:${feHttpPort}`,
    db:         e.DORIS_DB       || 'bench_db',
    authHeader: `Basic ${encoding.b64encode(`${dorisUser}:${dorisPassword}`)}`,
  },
  kafka: {
    brokers: (e.KAFKA_BROKERS || 'localhost:9092').split(','),
    topic:    e.KAFKA_TOPIC   || 'bench_events',
  },
  ingest: {
    vus:          parseInt(e.INGEST_VUS                  || '10'),
    duration:              e.INGEST_DURATION             || '300s',
    batchSize:    parseInt(e.INGEST_MESSAGE_BATCH_SIZE   || '100'),
    userPoolSize: parseInt(e.USER_POOL_SIZE              || '100000'),
  },
  query: {
    vusPoint:     parseInt(e.QUERY_VUS_POINT     || '10'),
    vusAggregate: parseInt(e.QUERY_VUS_AGGREGATE || '5'),
    vusJoin:      parseInt(e.QUERY_VUS_JOIN      || '3'),
    duration:              e.QUERY_DURATION      || '120s',
  },
};
