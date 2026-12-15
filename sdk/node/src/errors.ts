// Errors. Every failure from DriplyDB is a DriplyError with a stable `code`; there
// is one subclass per code, so callers can use either `instanceof` or `err.code`.

/** The stable error codes, the same in every DriplyDB SDK and the C ABI. */
export type ErrorCode =
  | "conflict"
  | "invalid_input"
  | "unauthorized"
  | "quota_exhausted"
  | "corruption"
  | "io"
  | "cancelled"
  | "internal"
  | "addon_not_found";

export class DriplyError extends Error {
  readonly code: ErrorCode;

  constructor(message: string, code: ErrorCode) {
    super(message);
    this.code = code;
    this.name = new.target.name;
  }
}

/** A version check failed: compare-and-set mismatch, stale fencing token, lease held. */
export class ConflictError extends DriplyError {
  constructor(message: string) {
    super(message, "conflict");
  }
}

/** A bad argument: wrong type, bad name or query, closed database or transaction. */
export class InvalidInputError extends DriplyError {
  constructor(message: string) {
    super(message, "invalid_input");
  }
}

/** Not permitted: wrong workspace, wrong or missing encryption key, collection not allowed. */
export class UnauthorizedError extends DriplyError {
  constructor(message: string) {
    super(message, "unauthorized");
  }
}

/** A bound was hit: storage quota, scan limit, writer queue. */
export class QuotaExhaustedError extends DriplyError {
  constructor(message: string) {
    super(message, "quota_exhausted");
  }
}

/** Stored bytes could not be decoded: the file is damaged or is not a database. */
export class CorruptionError extends DriplyError {
  constructor(message: string) {
    super(message, "corruption");
  }
}

/** The operating system or the storage engine failed. */
export class StorageIOError extends DriplyError {
  constructor(message: string) {
    super(message, "io");
  }
}

/** A deadline passed: query timeout, or a transaction left idle too long. */
export class CancelledError extends DriplyError {
  constructor(message: string) {
    super(message, "cancelled");
  }
}

/** A bug inside DriplyDB was caught. Please report it. */
export class InternalError extends DriplyError {
  constructor(message: string) {
    super(message, "internal");
  }
}

/** The native addon for this platform could not be found or loaded. */
export class AddonNotFoundError extends DriplyError {
  constructor(message: string) {
    super(message, "addon_not_found");
  }
}

/** The error for a status byte from the addon (the C ABI's numbers). */
export function errorFor(status: number, message: string): DriplyError {
  switch (status) {
    case 1:
      return new ConflictError(message);
    case 2:
      return new InvalidInputError(message);
    case 3:
      return new UnauthorizedError(message);
    case 4:
      return new QuotaExhaustedError(message);
    case 5:
      return new CorruptionError(message);
    case 6:
      return new StorageIOError(message);
    case 7:
      return new CancelledError(message);
    default:
      return new InternalError(message || `unknown error status ${status}`);
  }
}
