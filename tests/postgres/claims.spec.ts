/**
 * Claims lease no more than their `limit`, whatever plan PostgreSQL picks: with the statistics of a table analysed while
 * it was empty, it reads the rows to claim again for each row it updates.
 */
import { PostgresWorkflowStore } from '../../lib/postgres/index.js';
import { openPglite } from './support.js';

describe('claims on a table analysed while it was empty', () => {
  let client: Awaited<ReturnType<typeof openPglite>>;
  let store: PostgresWorkflowStore;
  const lease = { owner: 'worker', token: 'token', now: 1_000, leaseUntil: 31_000, limit: 1 };

  beforeAll(async () => {
    client = await openPglite();
    store = new PostgresWorkflowStore({ executor: client.executor });
    await store.migrate();
  });
  afterAll(() => client.close());

  /** Creates two rows, deletes them and analyses the table: PostgreSQL then takes it for one page with no rows. */
  async function analyseEmptied(table: string, create: (id: string) => Promise<unknown>) {
    await create('old-1');
    await create('old-2');
    await client.pglite.exec(`DELETE FROM nest_workflows.${table}`);
    await client.pglite.exec(`ANALYZE nest_workflows.${table}`);
  }

  it('claim() leases `limit` instances', async () => {
    const create = (id: string) => store.create({ id, workflow: 'order-fulfilment', version: 1, input: null, deadline: null, now: 0 });
    await analyseEmptied('instances', create);
    await create('a');
    await create('b');
    await create('c');

    const { instances } = await store.claim({ ...lease, workflows: [{ name: 'order-fulfilment', version: 1 }] });
    expect(instances.map(({ id }) => id)).toEqual(['a']);
  });

  it('claimSchedules() leases `limit` schedules', async () => {
    const save = (id: string) =>
      store.saveSchedule({ id, workflow: 'order-fulfilment', declared: false, spec: {}, input: null, paused: false, wakeAt: 0, state: {}, expectRevision: null, releaseLease: false, now: 0 });
    await analyseEmptied('schedules', save);
    await save('a');
    await save('b');
    await save('c');

    const schedules = await store.claimSchedules({ ...lease, workflows: ['order-fulfilment'] });
    expect(schedules.map(({ id }) => id)).toEqual(['a']);
  });
});
