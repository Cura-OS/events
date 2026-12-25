/**
 * The kinds of field an event may have. There is none for free text, so nobody can declare one: an event
 * carries ids, codes, times and versions. Whoever needs the content reads it from the service, with the own
 * rights.
 */
export interface Field {
  readonly kind: string;
  /** Printed in the table that a person reads. */
  readonly describe: string;
  readonly optional?: true;
  readonly person?: true;
  readonly money?: true;
  /** Says more than its kind tells, for example a date beside a person, which can be a birthday. */
  readonly look?: string;
  readonly fields?: Fields;
  readonly item?: Field;
  valid(value: unknown): boolean;
}

export type Fields = Readonly<Record<string, Field>>;

const FIELD_NAME = /^[a-z][a-zA-Z0-9_]{0,63}$/;
const CODE = /^[a-z0-9][a-z0-9._-]{0,63}$/;
const NAME = /^[A-Za-z][A-Za-z0-9_]{0,63}$/;
// Version and variant are checked, so a telephone number with zeros before it is no UUID.
const UUID_SOURCE = '[0-9a-f]{8}-[0-9a-f]{4}-[1-8][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}';
export const UUID = new RegExp(`^${UUID_SOURCE}$`);
const DEFAULT_MAX_COUNT = 100_000;
/** A hundred thousand of a currency with a hundred coins. */
const DEFAULT_MAX_AMOUNT = 10_000_000;

const text = (value: unknown, form: RegExp): boolean => typeof value === 'string' && form.test(value);

export function uuid(options: { readonly of?: 'person' } = {}): Field {
  return {
    kind: 'uuid',
    describe: options.of === 'person' ? 'id of a person' : 'id',
    ...(options.of === 'person' ? { person: true as const } : {}),
    valid: (value) => text(value, UUID),
  };
}

export function code(entries: readonly string[]): Field {
  if (entries.length === 0) throw new Error('a list of codes needs an entry');
  for (const entry of entries) {
    if (!CODE.test(entry)) throw new Error('a code has no spaces and at most 64 characters');
  }
  const known = new Set(entries);
  return {
    kind: 'code',
    describe: `one of: ${entries.join(', ')}`,
    valid: (value) => typeof value === 'string' && known.has(value),
  };
}

/**
 * One of a fixed list of names out of the code, such as `CREATE`, `TenantSettings` or `mfaRequired`. For an event
 * whose words are part of a seal and cannot be written small. New events take `code`.
 */
export function name(entries: readonly string[]): Field {
  if (entries.length === 0) throw new Error('a list of names needs an entry');
  for (const entry of entries) {
    if (!NAME.test(entry)) throw new Error('a name out of the code has only letters, digits and _');
  }
  const known = new Set(entries);
  return {
    kind: 'name',
    describe: `one of the names: ${entries.join(', ')}`,
    valid: (value) => typeof value === 'string' && known.has(value),
  };
}

/** A time in UTC, written the way `toISOString` does. */
export function instant(): Field {
  return {
    kind: 'instant',
    describe: 'time',
    valid: (value) =>
      text(value, /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}Z$/) &&
      !Number.isNaN(Date.parse(value as string)),
  };
}

export function date(): Field {
  return {
    kind: 'date',
    describe: 'day',
    look: 'a day beside a person can be a birthday',
    valid: (value) =>
      text(value, /^\d{4}-\d{2}-\d{2}$/) && !Number.isNaN(Date.parse(`${value as string}T00:00:00Z`)),
  };
}

/** A whole number with a small limit, because a large one can be a telephone number. */
export function count(options: { readonly max?: number } = {}): Field {
  const max = options.max ?? DEFAULT_MAX_COUNT;
  if (!Number.isSafeInteger(max) || max < 0) throw new Error('the limit of a count is a whole number');
  return {
    kind: 'count',
    describe: `whole number up to ${max}`,
    ...(max > DEFAULT_MAX_COUNT ? { look: 'a large number can be a telephone number' } : {}),
    valid: (value) => Number.isSafeInteger(value) && (value as number) >= 0 && (value as number) <= max,
  };
}

export function flag(): Field {
  return { kind: 'flag', describe: 'yes or no', valid: (value) => typeof value === 'boolean' };
}

/** A checksum. Made with a salt or a secret, because short content is found by trying. */
export function hash(hexCharacters = 64): Field {
  const form = new RegExp(`^[0-9a-f]{${hexCharacters}}$`);
  return {
    kind: 'hash',
    describe: `checksum of ${hexCharacters} characters`,
    look: 'needs a salt or a secret when its content is short',
    valid: (value) => text(value, form),
  };
}

/** `<kind>:<uuid>`, for something that stands in another service. */
export function ref(kinds: readonly string[]): Field {
  if (kinds.length === 0 || kinds.some((kind) => !/^[a-z][a-z0-9-]{0,31}$/.test(kind))) {
    throw new Error('a reference names its kinds in small letters');
  }
  const form = new RegExp(`^(?:${kinds.join('|')}):${UUID_SOURCE}$`);
  return {
    kind: 'ref',
    describe: `reference to: ${kinds.join(', ')}`,
    valid: (value) => text(value, form),
  };
}

/** Money without a person, in the smallest coin. The currency stands beside it as a code. */
export function amount(options: { readonly max?: number } = {}): Field {
  const max = options.max ?? DEFAULT_MAX_AMOUNT;
  if (!Number.isSafeInteger(max) || max < 0) throw new Error('the limit of an amount is a whole number');
  return {
    kind: 'amount',
    describe: `amount in the smallest coin up to ${max}`,
    money: true,
    look: 'a large amount can be a telephone number',
    valid: (value) => Number.isSafeInteger(value) && Math.abs(value as number) <= max,
  };
}

export function list(item: Field, options: { readonly max?: number } = {}): Field {
  const max = options.max ?? 1_000;
  return {
    kind: 'list',
    describe: `list of up to ${max}`,
    item,
    valid: (value) => Array.isArray(value) && value.length <= max && value.every((each) => item.valid(each)),
  };
}

export function object(fields: Fields): Field {
  assertFieldNames(fields);
  return { kind: 'object', describe: 'group', fields, valid: (value) => problem(fields, value) === undefined };
}

export function optional(field: Field): Field {
  return { ...field, optional: true, valid: (value) => value === undefined || field.valid(value) };
}

export function assertFieldNames(fields: Fields): void {
  for (const name of Object.keys(fields)) {
    if (!FIELD_NAME.test(name)) throw new Error('a field has a name of letters, digits and _');
  }
}

/** Names what is wrong. An unknown field is not named: its name is a word of the caller. */
export function problem(fields: Fields, value: unknown): string | undefined {
  if (value === null || typeof value !== 'object' || Array.isArray(value)) return 'not an object';
  const own = value as Record<string, unknown>;
  if (Object.keys(own).some((name) => !Object.hasOwn(fields, name))) return 'unknown field';
  for (const [name, field] of Object.entries(fields)) {
    if (own[name] === undefined && field.optional) continue;
    if (field.fields) {
      const inner = problem(field.fields, own[name]);
      if (inner !== undefined) return inner === 'unknown field' ? `${name}: ${inner}` : `${name}.${inner}`;
    } else if (!field.valid(own[name])) {
      return name;
    }
  }
  return undefined;
}

/** Every field with its path, also the ones inside lists and groups. */
export function* walk(fields: Fields, path = ''): Generator<readonly [string, Field]> {
  for (const [name, field] of Object.entries(fields)) {
    const own = `${path}${name}`;
    yield [own, field];
    if (field.fields) yield* walk(field.fields, `${own}.`);
    if (field.item) {
      yield* field.item.fields ? walk(field.item.fields, `${own}[].`) : [[`${own}[]`, field.item] as const];
    }
  }
}
