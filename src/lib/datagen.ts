// Pure data generation — no network calls, no K6 APIs beyond what's built-in.

const EVENT_TYPES = ['view', 'click', 'search', 'add_to_cart', 'purchase', 'refund'] as const;
const CATEGORIES  = ['electronics', 'clothing', 'books', 'food', 'sports', 'home', 'toys', 'beauty', 'automotive', 'garden'] as const;
const REGIONS     = ['us-east', 'us-west', 'eu-central', 'ap-south', 'ap-northeast'] as const;
const COUNTRIES   = ['US', 'UK', 'DE', 'FR', 'JP', 'CN', 'BR', 'IN', 'CA', 'AU'] as const;
const TIERS       = ['bronze', 'silver', 'gold', 'platinum'] as const;

export interface EventRecord {
  event_id:         string;
  user_id:          number;
  event_type:       string;
  category:         string;
  amount:           number;
  region:           string;
  /** "YYYY-MM-DD HH:MM:SS" — Doris DATETIME format */
  ts:               string;
  /** Unix epoch milliseconds; stored as BIGINT in Doris for latency arithmetic */
  kafka_produce_ts: number;
}

export interface UserRecord {
  user_id:    number;
  username:   string;
  age:        number;
  country:    string;
  tier:       string;
  created_at: string;
}

function choice<T>(arr: readonly T[]): T {
  return arr[Math.floor(Math.random() * arr.length)];
}

function randInt(min: number, max: number): number {
  return Math.floor(Math.random() * (max - min + 1)) + min;
}

/** "YYYY-MM-DD HH:MM:SS" */
function fmtDatetime(d: Date): string {
  const p = (n: number) => String(n).padStart(2, '0');
  return `${d.getFullYear()}-${p(d.getMonth() + 1)}-${p(d.getDate())} ` +
         `${p(d.getHours())}:${p(d.getMinutes())}:${p(d.getSeconds())}`;
}

/**
 * Generate a single bench_events record.
 *
 * @param vuId        K6 __VU (identifies the virtual user)
 * @param iter        K6 __ITER (iteration counter for this VU)
 * @param seq         Position within the current produce batch (0-based)
 * @param userPoolSize Upper bound for user_id; should match seeded bench_users count
 */
export function generateEvent(
  vuId: number,
  iter: number,
  seq: number,
  userPoolSize: number,
): EventRecord {
  const now       = new Date();
  const eventType = choice(EVENT_TYPES);

  let amount = 0;
  if (eventType === 'purchase') {
    amount = parseFloat((Math.random() * 500 + 1).toFixed(2));
  } else if (eventType === 'refund') {
    amount = -parseFloat((Math.random() * 100 + 1).toFixed(2));
  }

  return {
    event_id:         `${vuId}-${iter}-${seq}`,
    user_id:          randInt(1, userPoolSize),
    event_type:       eventType,
    category:         choice(CATEGORIES),
    amount,
    region:           choice(REGIONS),
    ts:               fmtDatetime(now),
    kafka_produce_ts: now.getTime(),
  };
}
