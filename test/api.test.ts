/** Mirrors tests/api.rs. */
import assert from 'node:assert/strict';
import { after, before, beforeEach, describe, it } from 'node:test';
import { chudNames, startApp, TestApp, truncateChuds } from './helpers';

let t: TestApp;

const post = (name: string) =>
  fetch(`${t.base}/api/chuds`, {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify({ name }),
  });

describe('api', () => {
  before(async () => (t = await startApp()));
  after(() => t.close());
  beforeEach(() => truncateChuds(t.pool));

  it('reports the framework version', async () => {
    const body = await (await fetch(`${t.base}/api/version`)).json();
    assert.match(body.nestjs, /^\d+\.\d+\.\d+/);
  });

  it('creates and stores a chud', async () => {
    const response = await post('Mikku');
    assert.equal(response.status, 200);
    assert.equal((await response.json()).name, 'Mikku');
    assert.deepEqual(await chudNames(t.pool), ['Mikku']);
  });

  it('lists and filters chuds by name', async () => {
    for (const name of ['Chud Mikku', 'Taylor', 'Another Chud']) await post(name);
    const all = await (await fetch(`${t.base}/api/chuds`)).json();
    assert.deepEqual(all.map((c: { name: string }) => c.name), ['Chud Mikku', 'Taylor', 'Another Chud']);
    const filtered = await (await fetch(`${t.base}/api/chuds?name=chud`)).json();
    assert.deepEqual(filtered.map((c: { name: string }) => c.name), ['Chud Mikku', 'Another Chud']);
  });

  it('shows a single chud and 404s a missing one', async () => {
    const { id } = await (await post('Mikku')).json();
    assert.equal(typeof id, 'number');
    assert.deepEqual((await (await fetch(`${t.base}/api/chuds/${id}`)).json()).name, 'Mikku');
    assert.equal((await fetch(`${t.base}/api/chuds/999`)).status, 404);
  });
});
