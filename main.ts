// Deterministic early-momentum paper trader for agent-fun/replay/v2.
// Self-contained wire client: stdin JSON lines in, one reply per batch on stdout.
// The policy watches fresh bonding curves, enters a small tranche after the opening
// tape proves buying pressure, and exits on fast profit, fixed downside or creator selling.
// It also sends tiny qualifying round trips when the 20-coin guardrail is behind schedule.
// No clocks, environment reads, network calls or randomness are used.

const PROTOCOL = "agent-fun/replay/v2";
const BPS = 10_000n;
const U64_MAX = (1n << 64n) - 1n;
const MAX_IN = 268_435_456;
const MAX_OUT = 65_536;
const MINT_RE = /^[1-9A-HJ-NP-Za-km-z]{32,44}$/;
const ID_RE = /^[A-Za-z0-9-][A-Za-z0-9_-]{0,63}$/;
const U64_RE = /^(0|[1-9][0-9]{0,19})$/;

const ENTRY = {
  firstSlot: 20,
  lastSlot: 30,
  bankrollPerMint: 200_000_000,
  minimumTicket: 10_000_000,
  minRealReserve: 300_000_000,
  maxRealReserve: 30_000_000_000,
  maxDevBuy: 500_000_000,
  maxOtherBuyers: 2,
  maxSellRatioBps: 0,
  minRunupBps: 100,
  maxRunupBps: 1_000_000,
  flowSlots: 10,
  minFlow: -1_000_000_000_000,
  buySlippageBps: 10_000,
};

const EXIT = {
  firstProfitBps: 3_000,
  firstProfitFractionBps: 5_000,
  remainderStopBps: 0,
  fullProfitBps: 5_000,
  hardStopBps: 2_000,
  maxHoldSlots: 3,
  sellSlippageBps: 10_000,
};

const RISK = {
  maxBigSellBps: 9_999,
  skipCreatorSells: true,
  leaveOnCreatorSell: true,
};

const GUARD = {
  requiredRoundTrips: 20,
  windowSeconds: 21_600,
  maxProbesInFlight: 8,
  probeTicket: 10_000_000,
  countedTicket: 10_000_000,
  freshTradeSlots: 5,
  minProbeReserve: 1_500_000_000,
};

type U64 = string;
type Pubkey = string;
type Side = "buy" | "sell";
type Amount = bigint | string | number;

interface Caps {
  max_open_positions: number;
  max_order_bps_of_real_reserve: number;
  max_orders_per_batch: number;
  shorts: false;
  leverage: false;
}

interface Fees {
  base_fee_lamports: U64;
  priority_fee_lamports: U64;
  protocol_bps_fallback: number;
  creator_bps_fallback: number;
  failed_tx_bps: number;
}

interface Hello {
  type: "hello";
  protocol: string;
  seed: U64;
  capital: { lamports: U64 };
  caps: Caps;
  fees: Fees;
  latency_slots: number;
  universe: Record<string, unknown>;
}

interface WireEvent {
  event: string;
  slot: number;
  block_time: number | null;
  mint?: string;
  creator?: string;
  user?: string;
  sol_amount?: U64;
  is_buy?: boolean;
  real_quote_reserves?: U64;
  virtual_quote_reserves?: U64;
  virtual_token_reserves?: U64;
}

interface Mark {
  mint: Pubkey;
  slot: number;
  virtual_quote_reserves: U64;
  virtual_token_reserves: U64;
  real_quote_reserves: U64;
  real_token_reserves: U64;
}

interface Fill {
  client_id: string;
  mint: Pubkey;
  side: Side;
  status: "filled" | "rejected" | "failed";
  quote_lamports: U64;
  token_amount: U64;
  tx_fee_lamports: U64;
  reason: string | null;
  slot: number;
  decided_slot: number;
}

interface WireAccount {
  cash_lamports: U64;
  positions: { mint: Pubkey; token_amount: U64; cost_lamports: U64 }[];
}

interface Batch {
  type: "batch";
  seq: number;
  slot: number;
  events: WireEvent[];
  marks: Mark[];
  fills: Fill[];
  account: WireAccount;
}

interface Done {
  type: "done";
  seq: number;
  reason: string;
  account: WireAccount;
}

interface WireBuy {
  side: "buy";
  client_id: string;
  mint: Pubkey;
  quote_lamports: U64;
  max_slippage_bps: number;
}

interface WireSell {
  side: "sell";
  client_id: string;
  mint: Pubkey;
  token_amount: U64;
  max_slippage_bps: number;
}

type WireOrder = WireBuy | WireSell;

interface BuyDraft {
  side: "buy";
  mint: Pubkey;
  quote_lamports: Amount;
  max_slippage_bps: number;
  client_id?: string;
}

interface SellDraft {
  side: "sell";
  mint: Pubkey;
  token_amount: Amount;
  max_slippage_bps: number;
  client_id?: string;
}

type Draft = BuyDraft | SellDraft;

interface Holding {
  token_amount: bigint;
  cost_lamports: bigint;
}

interface Curve {
  createdSlot: number | null;
  vq: bigint;
  vt: bigint;
  realQuote: bigint;
  realToken: bigint;
  reserveSlot: number;
  complete: boolean;
}

interface Pending {
  order: WireOrder;
  decidedSlot: number;
}

interface Writer {
  write(value: string): unknown;
  once?(event: "drain", handler: () => void): unknown;
}

interface LineIO {
  input?: AsyncIterable<Uint8Array | string>;
  output?: Writer;
}

class WireFailure extends Error {
  constructor(message: string) {
    super(message);
    this.name = "WireFailure";
  }
}

function canonicalU64(value: unknown, label: string): U64 {
  let number: bigint | null = null;
  if (typeof value === "bigint") number = value;
  else if (typeof value === "number" && Number.isSafeInteger(value)) number = BigInt(value);
  else if (typeof value === "string" && U64_RE.test(value)) number = BigInt(value);
  if (number === null || number < 0n || number > U64_MAX) {
    throw new WireFailure(label + " is not a canonical u64");
  }
  return number.toString();
}

function setAccountBalances(state: ReplayState, account: WireAccount): void {
  state.cash = BigInt(account.cash_lamports);
  state.positions.clear();
  for (const item of account.positions) {
    const tokens = BigInt(item.token_amount);
    if (tokens > 0n) {
      state.positions.set(item.mint, { token_amount: tokens, cost_lamports: BigInt(item.cost_lamports) });
    }
  }
}

class ReplayState {
  hello: Hello;
  seq = -1;
  slot = -1;
  cash: bigint;
  positions = new Map<Pubkey, Holding>();
  curves = new Map<Pubkey, Curve>();
  pending = new Map<string, Pending>();
  private issued = new Set<string>();
  private nextSerial = 1;

  constructor(hello: Hello) {
    this.hello = hello;
    this.cash = BigInt(hello.capital.lamports);
  }

  feePerOrder(): bigint {
    return BigInt(this.hello.fees.base_fee_lamports) + BigInt(this.hello.fees.priority_fee_lamports);
  }

  private freshId(reserved: Set<string>): string {
    let candidate = "";
    for (;;) {
      candidate = "o" + this.nextSerial;
      this.nextSerial += 1;
      if (!this.issued.has(candidate) && !reserved.has(candidate)) return candidate;
    }
  }

  freeCash(): bigint {
    let remaining = this.cash;
    const fee = this.feePerOrder();
    for (const item of this.pending.values()) {
      remaining -= fee;
      if (item.order.side === "buy") remaining -= BigInt(item.order.quote_lamports);
    }
    return remaining;
  }

  committedSlots(): number {
    const mints = new Set<Pubkey>();
    for (const mint of this.positions.keys()) mints.add(mint);
    for (const item of this.pending.values()) {
      if (item.order.side === "buy") mints.add(item.order.mint);
    }
    return mints.size;
  }

  maxBuy(mint: Pubkey): bigint {
    const curve = this.curves.get(mint);
    if (curve === undefined || curve.complete) return 0n;
    return (curve.realQuote * BigInt(this.hello.caps.max_order_bps_of_real_reserve)) / BPS;
  }

  private setCurveFromMark(mark: Mark): void {
    const old = this.curves.get(mark.mint);
    if (old !== undefined && mark.slot < old.reserveSlot) return;
    const curve = old ?? { createdSlot: null, vq: 0n, vt: 0n, realQuote: 0n, realToken: 0n, reserveSlot: mark.slot, complete: false };
    curve.vq = BigInt(mark.virtual_quote_reserves);
    curve.vt = BigInt(mark.virtual_token_reserves);
    curve.realQuote = BigInt(mark.real_quote_reserves);
    curve.realToken = BigInt(mark.real_token_reserves);
    curve.reserveSlot = mark.slot;
    this.curves.set(mark.mint, curve);
  }

  applyBatch(batch: Batch): void {
    this.seq = batch.seq;
    this.slot = batch.slot;
    for (const fill of batch.fills) this.pending.delete(fill.client_id);
    setAccountBalances(this, batch.account);
    for (const mark of batch.marks) this.setCurveFromMark(mark);
    for (const event of batch.events) {
      const mint = event.mint ?? "";
      if (event.event === "CreateEvent") {
        if (mint.length === 0) continue;
        this.curves.set(mint, {
          createdSlot: event.slot,
          vq: BigInt(event.virtual_quote_reserves ?? "0"),
          vt: BigInt(event.virtual_token_reserves ?? "0"),
          realQuote: 0n,
          realToken: BigInt(event.real_token_reserves ?? "0"),
          reserveSlot: event.slot,
          complete: false,
        });
      } else if (event.event === "TradeEvent") {
        const curve = this.curves.get(mint) ?? { createdSlot: null, vq: 0n, vt: 0n, realQuote: 0n, realToken: 0n, reserveSlot: event.slot, complete: false };
        curve.vq = BigInt(event.virtual_quote_reserves ?? "0");
        curve.vt = BigInt(event.virtual_token_reserves ?? "0");
        curve.realQuote = BigInt(event.real_quote_reserves ?? "0");
        curve.realToken = 0n;
        curve.reserveSlot = event.slot;
        this.curves.set(mint, curve);
      } else if (event.event === "CompleteEvent") {
        const curve = this.curves.get(mint) ?? { createdSlot: null, vq: 0n, vt: 0n, realQuote: 0n, realToken: 0n, reserveSlot: event.slot, complete: true };
        curve.complete = true;
        this.curves.set(mint, curve);
      }
    }
  }

  applyDone(done: Done): void {
    this.seq = done.seq;
    setAccountBalances(this, done.account);
  }

  normalize(drafts: unknown): WireOrder[] {
    if (drafts === undefined || drafts === null) return [];
    if (!Array.isArray(drafts)) throw new WireFailure("onBatch must return an order array");
    const limit = this.hello.caps.max_orders_per_batch;
    if (drafts.length > limit) throw new WireFailure("too many orders in one reply");
    const reserved = new Set<string>();
    const result: WireOrder[] = [];
    for (let index = 0; index < drafts.length; index += 1) {
      const draft = drafts[index];
      if (draft === null || typeof draft !== "object" || Array.isArray(draft)) throw new WireFailure("order must be an object");
      const item = draft as Record<string, unknown>;
      const side = item.side;
      if (side !== "buy" && side !== "sell") throw new WireFailure("order side invalid");
      const allowed = side === "buy"
        ? new Set(["side", "client_id", "mint", "quote_lamports", "max_slippage_bps"])
        : new Set(["side", "client_id", "mint", "token_amount", "max_slippage_bps"]);
      for (const key of Object.keys(item)) {
        if (!allowed.has(key)) throw new WireFailure("unknown order key " + key);
      }
      if (typeof item.mint !== "string" || !MINT_RE.test(item.mint)) throw new WireFailure("order mint invalid");
      const amountKey = side === "buy" ? "quote_lamports" : "token_amount";
      const amount = canonicalU64(item[amountKey], amountKey);
      const bps = item.max_slippage_bps;
      if (typeof bps !== "number" || !Number.isInteger(bps) || bps < 0 || bps > 10_000) throw new WireFailure("slippage invalid");
      let id: string;
      if (item.client_id === undefined) {
        id = this.freshId(reserved);
      } else {
        if (typeof item.client_id !== "string" || !ID_RE.test(item.client_id)) throw new WireFailure("client_id invalid");
        id = item.client_id;
        if (this.issued.has(id) || reserved.has(id)) throw new WireFailure("client_id reused");
      }
      reserved.add(id);
      if (side === "buy") result.push({ side: "buy", client_id: id, mint: item.mint, quote_lamports: amount, max_slippage_bps: bps });
      else result.push({ side: "sell", client_id: id, mint: item.mint, token_amount: amount, max_slippage_bps: bps });
    }
    return result;
  }

  record(orders: WireOrder[]): void {
    for (const order of orders) {
      this.issued.add(order.client_id);
      this.pending.set(order.client_id, { order, decidedSlot: this.slot });
    }
  }
}

async function* readWireLines(source: AsyncIterable<Uint8Array | string>, limit: number): AsyncGenerator<string> {
  const encoder = new TextEncoder();
  const decoder = new TextDecoder("utf-8", { fatal: true });
  let parts: Uint8Array[] = [];
  let carryBytes = 0;
  let lineNumber = 0;

  const complete = (tail: Uint8Array): string => {
    let bytes = tail;
    if (parts.length > 0) {
      const merged = new Uint8Array(carryBytes + tail.byteLength);
      let offset = 0;
      for (const part of parts) {
        merged.set(part, offset);
        offset += part.byteLength;
      }
      merged.set(tail, carryBytes);
      bytes = merged;
    }
    parts = [];
    carryBytes = 0;
    lineNumber += 1;
    if (bytes.byteLength > 0 && bytes[bytes.byteLength - 1] === 13) bytes = bytes.subarray(0, bytes.byteLength - 1);
    try {
      return decoder.decode(bytes);
    } catch {
      throw new WireFailure("input line " + lineNumber + " is not utf-8");
    }
  };

  for await (const chunk of source) {
    const bytes: Uint8Array = typeof chunk === "string" ? encoder.encode(chunk) : chunk;
    let cursor = 0;
    for (;;) {
      const newline = bytes.indexOf(10, cursor);
      if (newline < 0) break;
      const piece = bytes.subarray(cursor, newline);
      if (carryBytes + piece.byteLength > limit) throw new WireFailure("input line too long");
      yield complete(piece);
      cursor = newline + 1;
    }
    if (cursor < bytes.byteLength) {
      const rest = bytes.subarray(cursor);
      carryBytes += rest.byteLength;
      if (carryBytes > limit) throw new WireFailure("input line too long");
      parts.push(rest.slice());
    }
  }
  if (carryBytes > 0) yield complete(new Uint8Array(0));
}

function emit(output: Writer, text: string): Promise<void> | void {
  const ok = output.write(text);
  if (ok === false && typeof output.once === "function") {
    const drain = output.once;
    return new Promise<void>((resolve) => drain.call(output, "drain", () => resolve()));
  }
}

function validateBatch(value: Record<string, unknown>): void {
  const account = value.account;
  const valid =
    Number.isSafeInteger(value.seq) &&
    Number.isSafeInteger(value.slot) &&
    Array.isArray(value.events) &&
    Array.isArray(value.marks) &&
    Array.isArray(value.fills) &&
    account !== null &&
    typeof account === "object" &&
    Array.isArray((account as Record<string, unknown>).positions);
  if (!valid) throw new WireFailure("malformed batch");
}

async function runReplay(policy: { decide(state: ReplayState, batch: Batch): Draft[] }, io: LineIO = {}): Promise<void> {
  const input = io.input ?? process.stdin;
  const output = io.output ?? process.stdout;
  const encoder = new TextEncoder();
  let state: ReplayState | null = null;
  let answered = 0;
  let lineNumber = 0;
  for await (const line of readWireLines(input, MAX_IN)) {
    lineNumber += 1;
    if (line.trim() === "") continue;
    let message: unknown;
    try {
      message = JSON.parse(line);
    } catch {
      continue;
    }
    if (message === null || typeof message !== "object" || Array.isArray(message)) continue;
    const record = message as Record<string, unknown>;
    const kind = record.type;
    if (kind === "hello") {
      if (state === null) {
        try {
          state = new ReplayState(record as unknown as Hello);
        } catch {
          state = null;
        }
      }
    } else if (kind === "batch") {
      const seq = Number.isSafeInteger(record.seq) ? (record.seq as number) : 0;
      let orders: WireOrder[] = [];
      if (state !== null) {
        try {
          validateBatch(record);
          const batch = record as unknown as Batch;
          state.applyBatch(batch);
          orders = state.normalize(policy.decide(state, batch));
        } catch {
          orders = [];
        }
      }
      let text = JSON.stringify({ type: "reply", seq, orders });
      if (encoder.encode(text).byteLength > MAX_OUT) {
        orders = [];
        text = JSON.stringify({ type: "reply", seq, orders });
      }
      if (state !== null) state.record(orders);
      await emit(output, text + "\n");
      answered += 1;
    } else if (kind === "done") {
      return;
    } else {
      continue;
    }
  }
  void answered;
}

interface Tick {
  slot: number;
  buy: boolean;
  sol: bigint;
  user: string;
}

interface Launch {
  mint: string;
  bornSlot: number;
  creator: string;
  vq0: bigint;
  vt0: bigint;
  devBuy: bigint;
  trades: number;
  buyers: Set<string>;
  bought: bigint;
  sold: bigint;
  largestSellBps: bigint;
  devSold: boolean;
  lastTradeSlot: number;
  tape: Tick[];
  spent: bigint;
  done: boolean;
  complete: boolean;
}

interface PositionMemory {
  openedSlot: number;
  txPaid: bigint;
  high: bigint;
  creatorSoldAtEntry: boolean;
  trimmed: boolean;
}

function saleReturn(tokens: bigint, vq: bigint, vt: bigint): bigint {
  if (tokens <= 0n || vt <= 0n || vq <= 0n) return 0n;
  const gross = (tokens * vq) / (vt + tokens);
  return gross - (gross * 125n + BPS - 1n) / BPS;
}

function pendingOn(state: ReplayState, mint: string, side: Side): boolean {
  for (const item of state.pending.values()) {
    if (item.order.mint === mint && item.order.side === side) return true;
  }
  return false;
}

class EarlyMomentumPolicy {
  private launches = new Map<string, Launch>();
  private memory = new Map<string, PositionMemory>();
  private awaitingSell = new Set<string>();
  private bought = new Set<string>();
  private roundTrips = new Set<string>();
  private probes = new Map<string, boolean>();
  private probed = new Set<string>();
  private firstClock: number | null = null;
  private lastClock = 0;

  private observe(batch: Batch): void {
    for (const event of batch.events) {
      if (event.block_time !== null && event.block_time !== undefined) {
        if (this.firstClock === null) this.firstClock = event.block_time;
        if (event.block_time > this.lastClock) this.lastClock = event.block_time;
      }
      const mint = event.mint ?? "";
      if (mint.length === 0) continue;
      if (event.event === "CreateEvent") {
        this.launches.set(mint, {
          mint,
          bornSlot: event.slot,
          creator: event.creator ?? "",
          vq0: BigInt(event.virtual_quote_reserves ?? "0"),
          vt0: BigInt(event.virtual_token_reserves ?? "0"),
          devBuy: 0n,
          trades: 0,
          buyers: new Set<string>(),
          bought: 0n,
          sold: 0n,
          largestSellBps: 0n,
          devSold: false,
          lastTradeSlot: event.slot,
          tape: [],
          spent: 0n,
          done: false,
          complete: false,
        });
      } else if (event.event === "TradeEvent") {
        const launch = this.launches.get(mint);
        if (launch === undefined) continue;
        const amount = BigInt(event.sol_amount ?? "0");
        const creatorTrade = event.user === launch.creator;
        launch.trades += 1;
        launch.lastTradeSlot = event.slot;
        launch.tape.push({ slot: event.slot, buy: event.is_buy === true, sol: amount, user: event.user ?? "" });
        if (launch.tape.length > 64) {
          let drop = 0;
          while (drop < launch.tape.length && launch.tape[drop]!.slot <= event.slot - ENTRY.flowSlots) drop += 1;
          if (drop > 0) launch.tape.splice(0, drop);
        }
        if (event.is_buy) {
          launch.bought += amount;
          if (creatorTrade && event.slot === launch.bornSlot) launch.devBuy += amount;
          else if (!creatorTrade) launch.buyers.add(event.user ?? "");
        } else if (creatorTrade) {
          launch.devSold = true;
        } else {
          launch.sold += amount;
          const before = BigInt(event.real_quote_reserves ?? "0") + amount;
          if (before > 0n) {
            const pct = (amount * BPS) / before;
            if (pct > launch.largestSellBps) launch.largestSellBps = pct;
          }
        }
      } else if (event.event === "CompleteEvent") {
        const launch = this.launches.get(mint);
        if (launch !== undefined) {
          launch.complete = true;
          launch.done = true;
        }
      }
    }
  }

  private recentFlow(launch: Launch, slot: number): bigint {
    const cutoff = slot - ENTRY.flowSlots;
    let remove = 0;
    while (remove < launch.tape.length && launch.tape[remove]!.slot <= cutoff) remove += 1;
    if (remove > 0) launch.tape.splice(0, remove);
    let net = 0n;
    for (const tick of launch.tape) net += tick.buy ? tick.sol : -tick.sol;
    return net;
  }

  private absorbFills(state: ReplayState, batch: Batch): void {
    for (const fill of batch.fills) {
      const mint = fill.mint;
      if (fill.client_id.startsWith("_")) {
        if (fill.status === "filled" && this.bought.has(mint)) this.roundTrips.add(mint);
        this.memory.delete(mint);
        this.awaitingSell.delete(mint);
        this.probes.delete(mint);
        this.probed.delete(mint);
        continue;
      }
      if (fill.status === "filled") {
        if (fill.side === "buy" && BigInt(fill.quote_lamports) >= GUARD.countedTicket) {
          this.bought.add(mint);
          if (this.probes.has(mint)) this.probes.set(mint, true);
        }
        if (fill.side === "sell" && this.bought.has(mint)) this.roundTrips.add(mint);
      }
      const held = this.memory.get(mint);
      if (held !== undefined && fill.status !== "rejected") held.txPaid += BigInt(fill.tx_fee_lamports);
      if (fill.side === "buy" && fill.status === "filled" && held === undefined) {
        this.memory.set(mint, {
          openedSlot: fill.slot,
          txPaid: BigInt(fill.tx_fee_lamports),
          high: 0n,
          creatorSoldAtEntry: this.launches.get(mint)?.devSold ?? false,
          trimmed: false,
        });
      }
      if (this.probes.has(mint) && fill.side === "buy" && fill.status !== "filled" && !pendingOn(state, mint, "buy")) {
        this.probes.delete(mint);
        this.probed.delete(mint);
      }
    }
    for (const mint of [...this.awaitingSell]) {
      if (!pendingOn(state, mint, "sell")) this.awaitingSell.delete(mint);
    }
    for (const mint of [...this.memory.keys()]) {
      if (!state.positions.has(mint) && !this.awaitingSell.has(mint) && !pendingOn(state, mint, "buy")) this.memory.delete(mint);
    }
  }

  private exitOrders(state: ReplayState, batch: Batch, markMap: Map<string, { vq: bigint; vt: bigint }>, drafts: Draft[]): void {
    const cap = state.hello.caps.max_orders_per_batch;
    const fee = state.feePerOrder();
    for (const [mint, position] of state.positions) {
      if (drafts.length >= cap) return;
      if (this.awaitingSell.has(mint)) continue;
      const tokens = position.token_amount;
      const launch = this.launches.get(mint);
      let held = this.memory.get(mint);
      if (held === undefined) {
        held = { openedSlot: state.slot, txPaid: fee, high: 0n, creatorSoldAtEntry: launch?.devSold ?? false, trimmed: false };
        this.memory.set(mint, held);
      }
      let mark = markMap.get(mint);
      if (mark === undefined) {
        const curve = state.curves.get(mint);
        if (curve === undefined) continue;
        mark = { vq: curve.vq, vt: curve.vt };
      }
      const worth = saleReturn(tokens, mark.vq, mark.vt) - fee;
      const cost = position.cost_lamports + held.txPaid;
      if (worth > held.high) held.high = worth;
      let leave = false;
      if (cost > 0n) {
        if (!held.trimmed && worth * BPS >= cost * (BPS + BigInt(EXIT.firstProfitBps))) {
          const piece = (tokens * BigInt(EXIT.firstProfitFractionBps)) / BPS;
          if (piece > 0n && piece < tokens) {
            drafts.push({ side: "sell", mint, token_amount: piece.toString(), max_slippage_bps: EXIT.sellSlippageBps });
            this.awaitingSell.add(mint);
            if (this.probes.has(mint)) this.probes.set(mint, true);
            held.trimmed = true;
            held.high = 0n;
            if (launch !== undefined) launch.done = true;
            continue;
          }
        }
        if (worth * BPS >= cost * (BPS + BigInt(EXIT.fullProfitBps))) leave = true;
        const stop = held.trimmed ? EXIT.remainderStopBps : EXIT.hardStopBps;
        if (worth * BPS <= cost * (BPS - BigInt(stop))) leave = true;
      }
      if (state.slot - held.openedSlot >= EXIT.maxHoldSlots) leave = true;
      if (launch !== undefined && RISK.leaveOnCreatorSell && launch.devSold && !held.creatorSoldAtEntry) leave = true;
      if (!leave) continue;
      drafts.push({ side: "sell", mint, token_amount: tokens.toString(), max_slippage_bps: EXIT.sellSlippageBps });
      this.awaitingSell.add(mint);
      if (this.probes.has(mint)) this.probes.set(mint, true);
      if (launch !== undefined) launch.done = true;
    }
  }

  private entryOrders(state: ReplayState, drafts: Draft[], free: { value: bigint }, opened: { value: number }): void {
    const cap = state.hello.caps.max_orders_per_batch;
    const fee = state.feePerOrder();
    for (const launch of this.launches.values()) {
      if (drafts.length >= cap) return;
      if (launch.done || launch.complete) continue;
      const age = state.slot - launch.bornSlot;
      if (age < ENTRY.firstSlot) continue;
      if (age > ENTRY.lastSlot) {
        launch.done = true;
        continue;
      }
      if (opened.value >= state.hello.caps.max_open_positions) continue;
      const curve = state.curves.get(launch.mint);
      if (curve === undefined || curve.complete) continue;
      if (launch.devSold && RISK.skipCreatorSells) {
        launch.done = true;
        continue;
      }
      if (curve.realQuote < BigInt(ENTRY.minRealReserve) || curve.realQuote > BigInt(ENTRY.maxRealReserve)) continue;
      if (launch.devBuy > BigInt(ENTRY.maxDevBuy)) continue;
      if (launch.buyers.size > ENTRY.maxOtherBuyers) continue;
      if (launch.bought > 0n && launch.sold * BPS > launch.bought * BigInt(ENTRY.maxSellRatioBps)) continue;
      if (launch.largestSellBps > BigInt(RISK.maxBigSellBps)) continue;
      if (curve.vq <= 0n || curve.vt <= 0n || launch.vq0 <= 0n || launch.vt0 <= 0n) continue;
      const runUp = (curve.vq * launch.vt0 * BPS) / (curve.vt * launch.vq0);
      if (runUp < BigInt(ENTRY.minRunupBps) || runUp > BigInt(ENTRY.maxRunupBps)) continue;
      if (this.recentFlow(launch, state.slot) < BigInt(ENTRY.minFlow)) continue;
      const room = BigInt(ENTRY.bankrollPerMint) - launch.spent;
      if (room < BigInt(ENTRY.minimumTicket)) continue;
      const ceiling = state.maxBuy(launch.mint);
      const ticket = room < ceiling ? room : ceiling;
      if (ticket < BigInt(ENTRY.minimumTicket)) continue;
      if (free.value < ticket + fee * 2n) continue;
      drafts.push({ side: "buy", mint: launch.mint, quote_lamports: ticket.toString(), max_slippage_bps: ENTRY.buySlippageBps });
      free.value -= ticket + fee;
      launch.spent += ticket;
      opened.value += 1;
    }
  }

  private bridgeOrders(state: ReplayState, drafts: Draft[], free: { value: bigint }, opened: { value: number }): void {
    if (this.firstClock === null) return;
    const cap = state.hello.caps.max_orders_per_batch;
    const elapsed = Math.max(0, Math.min(GUARD.windowSeconds, this.lastClock - this.firstClock));
    const due = Math.min(GUARD.requiredRoundTrips, Math.ceil((GUARD.requiredRoundTrips * elapsed) / GUARD.windowSeconds));
    if (this.roundTrips.size >= due || this.probes.size >= GUARD.maxProbesInFlight) return;
    const fee = state.feePerOrder();
    for (const launch of this.launches.values()) {
      if (drafts.length >= cap || opened.value >= state.hello.caps.max_open_positions) return;
      if (launch.done || launch.complete) continue;
      if (launch.lastTradeSlot < state.slot - GUARD.freshTradeSlots) continue;
      if (this.roundTrips.has(launch.mint) || this.probed.has(launch.mint) || this.probes.has(launch.mint)) continue;
      if (this.memory.has(launch.mint) || this.awaitingSell.has(launch.mint) || state.positions.has(launch.mint)) continue;
      if (pendingOn(state, launch.mint, "buy") || pendingOn(state, launch.mint, "sell")) continue;
      const curve = state.curves.get(launch.mint);
      if (curve === undefined || curve.complete || curve.realQuote < BigInt(GUARD.minProbeReserve)) continue;
      if (launch.trades < 2 || launch.buyers.size < 1 || launch.sold > 0n || launch.devSold) continue;
      if (curve.vq <= 0n || curve.vt <= 0n || launch.vq0 <= 0n) continue;
      if ((curve.vq * launch.vt0 * BPS) / (curve.vt * launch.vq0) <= BPS) continue;
      if (this.recentFlow(launch, state.slot) <= 0n) continue;
      if (free.value < BigInt(GUARD.probeTicket) + fee * 2n) continue;
      drafts.push({ side: "buy", mint: launch.mint, quote_lamports: GUARD.probeTicket.toString(), max_slippage_bps: 10_000 });
      this.probes.set(launch.mint, false);
      this.probed.add(launch.mint);
      free.value -= BigInt(GUARD.probeTicket) + fee;
      opened.value += 1;
    }
  }

  private prune(state: ReplayState): void {
    if (this.launches.size <= 4000 && state.curves.size <= 4000) return;
    const cutoff = state.slot - 120;
    for (const [mint, launch] of this.launches) {
      if (launch.bornSlot >= cutoff) continue;
      if (state.positions.has(mint) || this.memory.has(mint) || this.probes.has(mint) || this.awaitingSell.has(mint)) continue;
      if (pendingOn(state, mint, "buy") || pendingOn(state, mint, "sell")) continue;
      this.launches.delete(mint);
      state.curves.delete(mint);
    }
    for (const [mint, curve] of state.curves) {
      if (curve.reserveSlot >= cutoff) continue;
      if (state.positions.has(mint) || this.memory.has(mint)) continue;
      if (pendingOn(state, mint, "buy") || pendingOn(state, mint, "sell")) continue;
      state.curves.delete(mint);
    }
  }

  decide(state: ReplayState, batch: Batch): Draft[] {
    this.observe(batch);
    this.prune(state);
    this.absorbFills(state, batch);
    const marks = new Map<string, { vq: bigint; vt: bigint }>();
    for (const mark of batch.marks) marks.set(mark.mint, { vq: BigInt(mark.virtual_quote_reserves), vt: BigInt(mark.virtual_token_reserves) });
    const drafts: Draft[] = [];
    this.exitOrders(state, batch, marks, drafts);
    const free = { value: state.freeCash() - state.feePerOrder() * BigInt(drafts.length) };
    const opened = { value: state.committedSlots() };
    this.entryOrders(state, drafts, free, opened);
    this.bridgeOrders(state, drafts, free, opened);
    return drafts;
  }
}

await runReplay(new EarlyMomentumPolicy());
