import { describe, expect, test } from 'bun:test';
import { randomUUID } from 'node:crypto';
import { assertValue, defineEvent, EventCatalog, type EventOptions } from './define-event';
import * as f from './fields';

const WORDS = ['Jane Doe', 'has diabetes', '0791234567', 'jane@example.org', '', ' ', 'a\nb'];
const options: EventOptions = { topic: 'curaos.test.events.v1', person: false, key: 'tenant' };
const event = (fields: f.Fields, over: Partial<EventOptions> = {}) =>
  defineEvent('curaos.test.happened.v1', { ...options, ...over }, fields);

describe('no kind of field takes a word, a name or a number of a person', () => {
  const kinds: Record<string, f.Field> = {
    uuid: f.uuid(),
    code: f.code(['treatment', 'billing']),
    instant: f.instant(),
    date: f.date(),
    count: f.count(),
    flag: f.flag(),
    hash: f.hash(),
    ref: f.ref(['order']),
    amount: f.amount(),
    list: f.list(f.uuid()),
    object: f.object({ id: f.uuid() }),
  };
  test.each(Object.entries(kinds))('%s', (_name, field) => {
    for (const word of [...WORDS, [WORDS[0]], { id: WORDS[0] }, { [WORDS[0]!]: 1 }, null, Number.NaN, 1.5]) {
      expect(field.valid(word)).toBe(false);
    }
  });

  test('a telephone number is neither a count nor a UUID', () => {
    expect(f.count().valid(4_915_112_345_678)).toBe(false);
    expect(f.amount().valid(4_915_112_345_678)).toBe(false);
    expect([f.amount().valid(-1_999), f.amount().look]).toEqual([true, 'a large amount can be a telephone number']);
    expect(f.uuid().valid('00000000-0000-0000-0000-491511234567')).toBe(false);
    expect(f.uuid().valid(randomUUID())).toBe(true);
    expect(f.count({ max: 9_999_999_999 }).look).toContain('telephone');
  });

  test('a time and a day have to exist and have one way to be written', () => {
    expect(f.instant().valid(new Date().toISOString())).toBe(true);
    for (const bad of ['2026-12-25T10:00:00Z', '2026-13-25T10:00:00.000Z', '2026-12-25 Jane']) {
      expect(f.instant().valid(bad)).toBe(false);
    }
    expect([f.date().valid('2026-12-25'), f.date().valid('2026-19-39')]).toEqual([true, false]);
  });

  test('codes and kinds of a reference cannot be sentences', () => {
    for (const make of [() => f.code(['Jane Doe']), () => f.name(['Jane Doe']), () => f.name([]), () => f.name(['a-b']), () => f.code(['ok', 'x'.repeat(65)]), () => f.code([]), () => f.ref(['Jane Doe']), () => f.ref([])]) {
      expect(make).toThrow();
    }
  });
});

describe('a declaration', () => {
  test('refuses what breaks the rules, before anything is sent', () => {
    const person = f.uuid({ of: 'person' });
    const broken: (() => unknown)[] = [
      () => defineEvent('Jane Doe', options, { id: f.uuid() }),
      () => event({}),
      () => event({ 'Jane Doe': f.uuid() }),
      () => event({ who: person }),
      () => event({ who: person, paid: f.amount() }, { person: true }),
      () => event({ inner: f.object({ paid: f.amount() }) }, { person: true }),
      () => event({ whos: f.list(person) }),
      () => event({ id: f.uuid(), purpose: f.code(['a']) }, { key: 'purpose' }),
      () => event({ id: f.uuid() }, { key: 'missing' }),
      () => event({ id: f.uuid() }, { whenRefused: { skip: 'why' } }),
      () => event({ id: f.uuid() }, { ignoreInRepeat: ['at'] }),
      () => event({ id: f.uuid() }, { topic: 'Jane Doe' }),
    ];
    for (const make of broken) expect(make).toThrow();
    const good = event({ id: f.uuid() });
    expect(good.whenRefused).toBe('hold');
    expect(() => new EventCatalog([good, event({ id: f.uuid() })])).toThrow('twice');
  });

  test('a value is refused with the name of the field and never with what stood in it', () => {
    const definition = event({
      id: f.uuid(),
      note: f.optional(f.code(['a'])),
      group: f.object({ at: f.instant() }),
    });
    const good = { id: randomUUID(), group: { at: new Date().toISOString() } };
    expect(() => assertValue(definition, good)).not.toThrow();
    const cases: [unknown, string][] = [
      [{ ...good, id: 'Jane Doe' }, 'id'],
      [{ ...good, note: 'Jane Doe' }, 'note'],
      [{ ...good, 'Jane Doe': 1 }, 'unknown field'],
      [{ ...good, group: { ...good.group, 'Jane Doe': 1 } }, 'group: unknown field'],
      [{ ...good, group: { at: 'Jane Doe' } }, 'group.at'],
      [{ id: good.id }, 'group.not an object'],
      ['Jane Doe', 'not an object'],
    ];
    for (const [value, what] of cases) {
      expect(() => assertValue(definition, value)).toThrow(
        `event curaos.test.happened.v1 is refused: ${what}`,
      );
    }
  });

  test('the table shows every field, also inside lists, and marks what a person has to look at', () => {
    const catalog = new EventCatalog([
      event({ who: f.uuid({ of: 'person' }), days: f.list(f.object({ day: f.date() })) }, { person: true }),
    ]);
    expect(catalog.table().map((row) => [row.field, row.kind, row.look !== ''])).toEqual([
      ['who', 'uuid', false],
      ['days', 'list', false],
      ['days[].day', 'date', true],
    ]);
  });

  test('a name out of the code: only from its list, also inside a list', () => {
    const changed = f.list(f.name(['mfaRequired', 'theme']));
    expect(f.name(['CREATE', 'UPDATE']).valid('CREATE')).toBe(true);
    expect(f.name(['CREATE', 'UPDATE']).valid('create')).toBe(false);
    expect(changed.valid(['theme', 'mfaRequired'])).toBe(true);
    expect(changed.valid(['theme', 'Jane'])).toBe(false);
  });
});
