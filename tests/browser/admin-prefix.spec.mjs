import {test, expect} from '@playwright/test';
import {createServer, request} from 'node:http';
import {randomUUID} from 'node:crypto';
import {once} from 'node:events';

let proxy, origin;
const mounts = new Map([['/gateway', 18084], ['/api/my-gateway', 18085]]);

test.beforeAll(async () => {
  proxy = createServer((req, res) => {
    for (const [prefix, port] of mounts) {
      if (!req.url.startsWith(prefix + '/')) continue;
      const path = req.url.slice(prefix.length);
      const upstream = request({
        hostname: '127.0.0.1', port, path, method: req.method,
        headers: {...req.headers, 'x-forwarded-prefix': '//invalid.test', 'x-forwarded-host': 'invalid.test'},
      }, (response) => {
        res.writeHead(response.statusCode, {...response.headers, 'x-test-upstream': path});
        response.pipe(res);
      });
      upstream.on('error', () => res.writeHead(502).end());
      req.pipe(upstream);
      return;
    }
    res.writeHead(404).end();
  });
  proxy.listen(0, '127.0.0.1');
  await once(proxy, 'listening');
  origin = 'http://127.0.0.1:' + proxy.address().port;
});
test.afterAll(() => proxy.close());

for (const prefix of ['', ...mounts.keys()]) {
  test(`dashboard and assets at ${prefix}/admin with and without trailing slash`, async ({page, baseURL}) => {
    const base = (prefix ? origin : baseURL) + prefix + '/admin';
    const assets = new Map();
    page.on('response', response => {
      if (response.status() === 200 && response.url().startsWith(base + '/static/')) {
        assets.set(response.url().slice(base.length), response.headers()['x-test-upstream']);
      }
    });
    for (const slash of ['', '/']) {
      assets.clear();
      const response = await page.goto(base + slash);
      expect(response.status()).toBe(200);
      expect(response.url()).toBe(base + slash);
      if (prefix) expect(response.headers()['x-test-upstream']).toBe('/admin' + slash);
      expect(response.headers()['content-security-policy']).toContain("base-uri 'none'");
      for (const file of ['app.css', 'app.js', 'analytics-time.js']) {
        expect(assets.has('/static/' + file)).toBe(true);
        if (prefix) expect(assets.get('/static/' + file)).toBe('/admin/static/' + file);
      }
    }
    assets.clear();
    await page.getByRole('link', {name: 'Clients', exact: true}).click();
    await expect(page).toHaveURL(base + '/clients');
    await expect.poll(() => assets.has('/static/chevron-down.svg')).toBe(true);
    await page.reload();
    await page.goBack();
    await expect(page).toHaveURL(base + '/');
    await page.goForward();
    await expect(page).toHaveURL(base + '/clients');
  });
}

test('Admin REST writes use the public cookie path', async ({page}) => {
  const api = origin + '/gateway/admin/api';
  expect((await page.request.get(api + '/status')).status()).toBe(200);
  const cookie = (await page.context().cookies(api)).find(c => c.name === 'llmgw_csrf');
  expect(cookie.path).toBe('/gateway/admin');
  const result = await page.request.post(api + '/pools', {
    headers: {'X-CSRF-Token': cookie.value},
    data: {publicModelName: 'public-' + randomUUID(), upstreamModelName: 'local', enabled: true},
  });
  expect(result.status()).toBe(201);
  expect(result.headers()['x-test-upstream']).toBe('/admin/api/pools');
});

const base = '/api/my-gateway/admin';

test('proxy preserves authentication, CSRF and analytics redirects', async ({page}) => {
  const url = origin + base;
  expect((await fetch(url)).status).toBe(401);
  await page.goto(url + '/clients');
  const cookie = (await page.context().cookies()).find(c => c.name === 'llmgw_csrf');
  expect(cookie).toMatchObject({path: base, httpOnly: true, sameSite: 'Strict', secure: false});
  for (const form of [{}, {csrf_token: 'invalid'}]) {
    expect((await page.request.post(url + '/clients', {form})).status()).toBe(403);
  }
  expect((await page.request.get(url + '/api/status')).status()).toBe(200);
  const response = await page.request.get(url + '/analytics', {
    params: {from_local: '2026-08-26T09:00', to_local: '2026-08-26T12:00', limit: '100', usage_available: 'true'},
    maxRedirects: 0,
  });
  expect(response.status()).toBe(303);
  const target = new URL(response.headers().location, origin);
  expect(target.origin + target.pathname).toBe(url + '/analytics');
  expect(Object.fromEntries(target.searchParams)).toEqual({
    from: '2026-08-26T09:00:00Z', to: '2026-08-26T12:00:00Z', limit: '100', usage_available: 'true',
  });
  expect((await page.goto(target.href)).status()).toBe(200);
  await page.locator('#analytics-usage').selectOption('false');
  await page.getByRole('button', {name: 'Apply'}).click();
  await expect(page).toHaveURL(u => u.pathname === base + '/analytics' && u.searchParams.get('usage_available') === 'false');
  const csv = page.getByRole('link', {name: 'Download CSV'});
  await expect(csv).toHaveAttribute('href', new RegExp('^' + base + '/api/analytics/export\\.csv\\?'));
  expect((await page.request.get(origin + await csv.getAttribute('href'))).status()).toBe(200);
  await page.locator('.preset').first().click();
  await expect(page).toHaveURL(u => u.pathname === base + '/analytics' && u.searchParams.get('range') === '1h' && u.searchParams.get('usage_available') === 'false');
});

test('client, JS key creation, revocation, pool and backend forms through the proxy', async ({page}) => {
  const url = origin + base;
  const suffix = randomUUID();
  const client = 'client-' + suffix;
  const model = 'model-' + suffix;
  const backend = 'backend-' + suffix;
  const failures = [];
  page.on('pageerror', error => failures.push(error.message));
  page.on('response', response => {
    if (!response.url().startsWith(url + '/') || response.status() >= 400) failures.push(response.url());
  });
  await page.goto(url + '/clients');
  await page.getByLabel('Name', {exact: true}).fill(client);
  await page.getByRole('button', {name: 'Create client'}).click();
  await page.getByRole('row').filter({hasText: client}).getByRole('link', {name: 'Edit'}).click();
  await expect(page).toHaveURL(u => u.pathname === base + '/clients' && u.searchParams.has('edit') && u.hash === '#client-editor');
  await expect(page.locator('#edit-client-name')).toHaveValue(client);

  await page.getByRole('link', {name: 'API Keys'}).click();
  await page.getByLabel('Client', {exact: true}).selectOption({label: client});
  const created = page.waitForResponse(r => r.request().resourceType() === 'fetch' && r.url() === url + '/keys');
  await page.getByRole('button', {name: 'Generate API key'}).click();
  expect((await created).status()).toBe(200);
  await expect(page.locator('#one-time-secret')).toBeVisible();
  await expect(page).toHaveURL(url + '/keys');
  page.once('dialog', dialog => dialog.accept());
  const revoked = page.waitForResponse(r => r.request().method() === 'POST' && r.url() === url + '/keys');
  const keyRow = page.getByRole('row').filter({hasText: client});
  await keyRow.getByRole('button', {name: 'Revoke'}).click();
  expect((await revoked).status()).toBe(303);
  expect((await revoked).headers().location).toBe(base + '/keys');
  await expect(keyRow.getByRole('cell', {name: 'revoked'})).toBeVisible();

  await page.getByRole('link', {name: 'Backends'}).click();
  await page.locator('#public-model').fill(model);
  await page.locator('#upstream-model').fill('upstream-model');
  await page.getByRole('button', {name: 'Create pool'}).click();
  await page.locator('#backend-pool').selectOption({label: model});
  await page.locator('#backend-name').fill(backend);
  await page.locator('#backend-url').fill('http://127.0.0.1:1/' + suffix);
  await page.locator('#backend-enabled').uncheck();
  await page.getByRole('button', {name: 'Create backend'}).click();
  await expect(page.getByRole('cell', {name: backend})).toBeVisible();
  expect(failures).toEqual([]);
});
