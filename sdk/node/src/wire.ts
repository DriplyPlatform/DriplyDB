// The byte format values travel in between this package and the native addon.
// The Rust side, with the table of tags, is crates/driply-node/src/wire.rs. It is
// internal: the addon and this file always ship together.

import { InvalidInputError } from "./errors";

/** A value DriplyDB can store. */
export type Value =
  | null
  | boolean
  | number
  | bigint
  | string
  | Uint8Array
  | Value[]
  | { [key: string]: Value };

const T_NULL = 0;
const T_FALSE = 1;
const T_TRUE = 2;
const T_INT = 3;
const T_FLOAT = 4;
const T_STR = 5;
const T_BYTES = 6;
const T_LIST = 7;
const T_MAP = 8;

/** Deepest nesting of arrays and objects; the same limit as the addon. */
export const MAX_DEPTH = 128;

const I64_MIN = -(2n ** 63n);
const I64_MAX = 2n ** 63n - 1n;

const utf8 = new TextEncoder();
const fromUtf8 = new TextDecoder("utf-8", { fatal: true });

function isPlainObject(v: object): boolean {
  const proto = Object.getPrototypeOf(v);
  return proto === Object.prototype || proto === null;
}

function describe(v: unknown): string {
  if (v === undefined) return "undefined";
  if (typeof v === "object" && v !== null) return v.constructor?.name ?? "object";
  return typeof v;
}

class Writer {
  buf = new Uint8Array(256);
  view = new DataView(this.buf.buffer);
  pos = 0;

  ensure(n: number): void {
    if (this.pos + n <= this.buf.length) return;
    let size = this.buf.length * 2;
    while (size < this.pos + n) size *= 2;
    const next = new Uint8Array(size);
    next.set(this.buf.subarray(0, this.pos));
    this.buf = next;
    this.view = new DataView(next.buffer);
  }

  byte(b: number): void {
    this.ensure(1);
    this.buf[this.pos++] = b;
  }

  u32(n: number): void {
    this.ensure(4);
    this.view.setUint32(this.pos, n, true);
    this.pos += 4;
  }

  raw(bytes: Uint8Array): void {
    this.u32(bytes.length);
    this.ensure(bytes.length);
    this.buf.set(bytes, this.pos);
    this.pos += bytes.length;
  }

  text(s: string, path: string): void {
    // A string with a lone surrogate has no UTF-8 form; TextEncoder would silently
    // replace it, changing the data. Refuse it instead.
    const wf = (s as { isWellFormed?: () => boolean }).isWellFormed;
    if (typeof wf === "function" && !wf.call(s)) {
      throw new InvalidInputError(`${path}: the string contains a lone surrogate and is not valid Unicode`);
    }
    this.raw(utf8.encode(s));
  }

  value(v: unknown, path: string, depth: number): void {
    switch (typeof v) {
      case "boolean":
        this.byte(v ? T_TRUE : T_FALSE);
        return;
      case "number":
        if (Number.isSafeInteger(v)) {
          this.byte(T_INT);
          this.ensure(8);
          this.view.setBigInt64(this.pos, BigInt(v), true);
        } else {
          // Fractions, NaN, infinities and integers too large to be exact in a
          // JavaScript number are stored as 64-bit floats.
          this.byte(T_FLOAT);
          this.ensure(8);
          this.view.setFloat64(this.pos, v, true);
        }
        this.pos += 8;
        return;
      case "bigint":
        if (v < I64_MIN || v > I64_MAX) {
          throw new InvalidInputError(`${path}: ${v} does not fit in a signed 64-bit integer`);
        }
        this.byte(T_INT);
        this.ensure(8);
        this.view.setBigInt64(this.pos, v, true);
        this.pos += 8;
        return;
      case "string":
        this.byte(T_STR);
        this.text(v, path);
        return;
      case "object":
        break;
      default:
        throw new InvalidInputError(`${path}: a ${describe(v)} cannot be stored`);
    }
    if (v === null) {
      this.byte(T_NULL);
      return;
    }
    if (v instanceof Uint8Array) {
      this.byte(T_BYTES);
      this.raw(v);
      return;
    }
    if (depth >= MAX_DEPTH) {
      throw new InvalidInputError(
        `${path}: nested deeper than ${MAX_DEPTH} levels (or the value contains itself)`,
      );
    }
    if (Array.isArray(v)) {
      this.byte(T_LIST);
      this.u32(v.length);
      for (let i = 0; i < v.length; i++) {
        const item: unknown = v[i];
        if (item === undefined) {
          throw new InvalidInputError(`${path}[${i}]: undefined cannot be stored (use null)`);
        }
        this.value(item, `${path}[${i}]`, depth + 1);
      }
      return;
    }
    if (!isPlainObject(v)) {
      throw new InvalidInputError(
        `${path}: a ${describe(v)} cannot be stored; use plain objects, arrays, strings, numbers, ` +
          `bigints, booleans, null and Uint8Array (convert dates to numbers or strings)`,
      );
    }
    // Keys whose value is undefined are left out, as JSON.stringify does.
    const entries = Object.entries(v).filter(([, item]) => item !== undefined);
    this.byte(T_MAP);
    this.u32(entries.length);
    for (const [k, item] of entries) {
      this.text(k, path);
      this.value(item, `${path}.${k}`, depth + 1);
    }
  }
}

/** Encode a value (or a call's argument object). Throws InvalidInputError. */
export function encode(v: unknown, what = "value"): Uint8Array {
  const w = new Writer();
  w.value(v, what, 0);
  return w.buf.subarray(0, w.pos);
}

class Reader {
  view: DataView;
  pos: number;

  constructor(
    readonly buf: Uint8Array,
    start: number,
  ) {
    this.view = new DataView(buf.buffer, buf.byteOffset, buf.byteLength);
    this.pos = start;
  }

  u32(): number {
    const n = this.view.getUint32(this.pos, true);
    this.pos += 4;
    return n;
  }

  text(): string {
    const n = this.u32();
    const s = fromUtf8.decode(this.buf.subarray(this.pos, this.pos + n));
    this.pos += n;
    return s;
  }

  value(): Value {
    const tag = this.buf[this.pos++];
    switch (tag) {
      case T_NULL:
        return null;
      case T_FALSE:
        return false;
      case T_TRUE:
        return true;
      case T_INT: {
        const i = this.view.getBigInt64(this.pos, true);
        this.pos += 8;
        // Exact as a number when it can be; a bigint otherwise, so nothing is lost.
        return i >= BigInt(Number.MIN_SAFE_INTEGER) && i <= BigInt(Number.MAX_SAFE_INTEGER) ? Number(i) : i;
      }
      case T_FLOAT: {
        const f = this.view.getFloat64(this.pos, true);
        this.pos += 8;
        return f;
      }
      case T_STR:
        return this.text();
      case T_BYTES: {
        const n = this.u32();
        // A copy, as a plain Uint8Array (not a view into the addon's result buffer).
        const b = new Uint8Array(this.buf.subarray(this.pos, this.pos + n));
        this.pos += n;
        return b;
      }
      case T_LIST: {
        const n = this.u32();
        const out: Value[] = new Array<Value>(n);
        for (let i = 0; i < n; i++) out[i] = this.value();
        return out;
      }
      case T_MAP: {
        const n = this.u32();
        const out: { [key: string]: Value } = {};
        for (let i = 0; i < n; i++) {
          const k = this.text();
          const item = this.value();
          if (k === "__proto__") {
            // A stored key named "__proto__" is data, not the object's prototype.
            Object.defineProperty(out, k, { value: item, enumerable: true, writable: true, configurable: true });
          } else {
            out[k] = item;
          }
        }
        return out;
      }
      default:
        throw new Error(`driply: unknown value tag ${tag} from the native addon`);
    }
  }
}

/** Decode a value the addon wrote, starting at `start`. */
export function decode(buf: Uint8Array, start = 0): Value {
  return new Reader(buf, start).value();
}
