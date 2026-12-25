import { assertFieldNames, problem, walk, type Fields } from './fields';

/**
 * What happens when Kafka refuses a message for good, for a reason that lies in the message itself.
 *
 * `hold`: its key stands still and an alarm rings, all other keys go on. Right where the next message builds
 * on the one before: a chain of seals, a consent that was taken back.
 * `skip`: it is set aside and the next one goes. Only with a reason.
 */
export type WhenRefused = 'hold' | { readonly skip: string };

export interface EventOptions {
  readonly topic: string;
  /** The event is about a person. */
  readonly person: boolean;
  /** Messages of a topic with the same key stay in order. `tenant`, or the name of a field that holds an id. */
  readonly key: string;
  readonly whenRefused?: WhenRefused;
  /** Fields that may differ when the same event comes again, for example the time of the second try. */
  readonly ignoreInRepeat?: readonly string[];
}

export interface EventDefinition {
  readonly type: string;
  readonly topic: string;
  readonly person: boolean;
  readonly key: string;
  readonly whenRefused: WhenRefused;
  readonly ignoreInRepeat: readonly string[];
  readonly fields: Fields;
}

const EVENT_TYPE = /^[a-z][a-z0-9-]*(?:\.[a-z][a-z0-9-]*)+\.v[1-9][0-9]*$/;
const TOPIC = /^[a-z0-9][a-z0-9._-]{0,199}$/;

export function defineEvent(type: string, options: EventOptions, fields: Fields): EventDefinition {
  if (!EVENT_TYPE.test(type)) throw new Error('an event type looks like area.thing.happened.v1');
  const wrong = (what: string): never => {
    throw new Error(`event ${type}: ${what}`);
  };
  if (!TOPIC.test(options.topic)) wrong('the topic is no name of a topic');
  assertFieldNames(fields);
  const all = [...walk(fields)];
  if (all.length === 0) wrong('an event needs a field');
  const hasPerson = all.some(([, field]) => field.person);
  if (hasPerson && !options.person) wrong('it has the id of a person and says it is about none');
  if (options.person && all.some(([, field]) => field.money)) {
    wrong('an amount may not stand beside a person');
  }
  if (options.key !== 'tenant' && !['uuid', 'ref'].includes(fields[options.key]?.kind ?? '')) {
    wrong('the key is the tenant or a field that holds an id');
  }
  const ignoreInRepeat = options.ignoreInRepeat ?? [];
  if (ignoreInRepeat.some((name) => !Object.hasOwn(fields, name))) wrong('ignoreInRepeat names no field');
  const whenRefused = options.whenRefused ?? 'hold';
  if (whenRefused !== 'hold' && whenRefused.skip.trim().length < 10) wrong('skip needs a reason');
  return Object.freeze({
    type,
    topic: options.topic,
    person: options.person,
    key: options.key,
    whenRefused,
    ignoreInRepeat,
    fields,
  });
}

/** The events a service may send. A type that is not in it does not go out. */
export class EventCatalog {
  private readonly byType: ReadonlyMap<string, EventDefinition>;

  constructor(definitions: readonly EventDefinition[]) {
    const types = definitions.map((definition) => definition.type);
    if (new Set(types).size !== types.length) throw new Error('an event type is declared twice');
    this.byType = new Map(definitions.map((definition) => [definition.type, definition]));
  }

  get(type: string): EventDefinition | undefined {
    return this.byType.get(type);
  }

  types(): readonly string[] {
    return [...this.byType.keys()];
  }

  has(definition: EventDefinition): boolean {
    return this.byType.get(definition.type) === definition;
  }

  /** For the person who looks whether an event says too much. */
  table(): readonly EventTableRow[] {
    return [...this.byType.values()].flatMap((definition) =>
      [...walk(definition.fields)].map(([path, field]) => ({
        event: definition.type,
        topic: definition.topic,
        person: definition.person,
        whenRefused: definition.whenRefused === 'hold' ? 'hold' : `skip: ${definition.whenRefused.skip}`,
        field: path,
        kind: field.kind,
        describe: field.describe,
        look: field.look ?? '',
      })),
    );
  }
}

export interface EventTableRow {
  readonly event: string;
  readonly topic: string;
  readonly person: boolean;
  readonly whenRefused: string;
  readonly field: string;
  readonly kind: string;
  readonly describe: string;
  readonly look: string;
}

/** An event that may not go out. Names the event and the field, never a value. */
export class EventRefusedError extends Error {
  constructor(
    readonly eventType: string,
    readonly what: string,
  ) {
    super(`event ${eventType} is refused: ${what}`);
    this.name = 'EventRefusedError';
  }
}

export function assertValue(definition: EventDefinition, value: unknown): void {
  const what = problem(definition.fields, value);
  if (what !== undefined) throw new EventRefusedError(definition.type, what);
}
