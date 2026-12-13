import {test, expect} from '@playwright/test';

test('the completeness notice follows readers across replicas', async ({request, httpCredentials}) => {
  const replicas = new Set();
  for (let i = 0; i < 2; i++) {
    const response = await request.get('/admin/analytics', {
      headers: {Authorization: `Basic ${Buffer.from(`${httpCredentials.username}:${httpCredentials.password}`).toString("base64")}`},
    });
    expect(response.ok()).toBeTruthy();
    expect(await response.text()).toContain('Reports and CSV exports are best effort');
    replicas.add(response.headers()['x-test-replica']);
  }
  if (process.env.LLMGW_BROWSER_POSTGRES_DSN) expect(replicas.size).toBe(2);
});
