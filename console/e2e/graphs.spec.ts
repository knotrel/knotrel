import { expect, test } from '@playwright/test';
import { KnotrelServer, startConsole } from './harness';

/** Creates a graph directly on the server (the console never forwards POST). */
async function createGraph(
  server: KnotrelServer,
  name: string,
  headers: Record<string, string> = {},
): Promise<string> {
  const created = await server.call('POST', '/v1/graphs', { name }, headers);
  expect(created.status).toBe(201);
  return created.json.id as string;
}

test('graphs list: read-only, paged with the server cursor, detail re-read', async ({ page }) => {
  // More graphs than one page of 50; the local tenant's quota is raised for it.
  const server = await KnotrelServer.start({ KNOTREL_TENANT_MAX_GRAPHS: '60' });
  const ui = await startConsole(server.url);
  try {
    const ids: string[] = [];
    for (let i = 0; i < 55; i += 1) {
      ids.push(await createGraph(server, `graph-${String(i).padStart(2, '0')}`));
    }
    await page.goto(`${ui.url}#/graphs`);
    const panel = page.locator('#panel-graphs');
    await expect(panel.getByText('50 loaded')).toBeVisible();
    await expect(panel.getByText(/Read-only/)).toBeVisible();
    await panel.getByRole('button', { name: 'Load 50 more' }).click();
    await expect(panel.getByText('55 loaded')).toBeVisible();
    await expect(panel.getByText('End of list')).toBeVisible();
    // Ordered by identifier text, as the server documents.
    const shown = await panel.locator('tbody tr td:nth-child(2)').allTextContents();
    expect(shown).toEqual([...ids].sort());

    await panel.getByRole('button', { name: 'Graph graph-07' }).click();
    const detail = page.getByRole('region', { name: `Graph ${ids[7]}` });
    await expect(detail.getByText('local (no authentication)')).toBeVisible();
    await expect(detail.getByText('No metadata.')).toBeVisible();

    // The gateway contract of the harness forwards everything, so the
    // read-only rule is the UI's here; the container gateway is covered by
    // scripts/smoke-container.sh.
    await expect(panel.getByRole('button', { name: /create|delete/i })).toHaveCount(0);
  } finally {
    await ui.close();
    await server.stop();
  }
});

test.describe('console with KNOTREL_AUTH=gateway-identity', () => {
  let server: KnotrelServer;
  const admin = (tenant: string) => ({
    'x-knotrel-auth-subject': 'admin',
    'x-knotrel-auth-roles': 'graph-admin',
    'x-knotrel-auth-tenant': tenant,
  });

  test.beforeAll(async () => {
    server = await KnotrelServer.start({ KNOTREL_AUTH: 'gateway-identity' });
  });
  test.afterAll(async () => {
    await server?.stop();
  });

  test('an operator identity reaches the server and sees only its tenant', async ({ page }) => {
    await createGraph(server, 'acme-billing', admin('acme'));
    await createGraph(server, 'other-secret', admin('other'));
    const ui = await startConsole(server.url, {
      'x-knotrel-auth-subject': 'operator',
      'x-knotrel-auth-roles': 'probe,read,inspect,metrics',
      'x-knotrel-auth-tenant': 'acme',
    });
    try {
      await page.goto(`${ui.url}#/graphs`);
      await expect(page.getByRole('status').getByText('Connected')).toBeVisible();
      const panel = page.locator('#panel-graphs');
      await expect(panel.getByText('acme-billing')).toBeVisible();
      await expect(panel.getByText('other-secret')).toHaveCount(0);
      await panel.getByRole('button', { name: 'Graph acme-billing' }).click();
      await expect(page.locator('#panel-graphs').getByText('acme', { exact: true })).toBeVisible();
    } finally {
      await ui.close();
    }
  });

  test('without an identity: clear 401 messages', async ({ page }) => {
    const ui = await startConsole(server.url);
    try {
      await page.goto(ui.url);
      const overview = page.locator('#panel-overview');
      await expect(overview.getByText(/Not authenticated: the server requires/)).toBeVisible();
      await expect(overview.getByText('Not authenticated (401)')).toBeVisible();
      await page.getByRole('tab', { name: 'Graphs' }).click();
      const panel = page.locator('#panel-graphs');
      await expect(panel.getByText('Not authenticated (401)')).toBeVisible();
      await expect(panel.getByText(/authenticating gateway/)).toBeVisible();
    } finally {
      await ui.close();
    }
  });

  test('missing role and missing tenant: clear 403 messages', async ({ page }) => {
    const ui = await startConsole(server.url, {
      'x-knotrel-auth-subject': 'probe-only',
      'x-knotrel-auth-roles': 'probe',
    });
    try {
      await page.goto(ui.url);
      await expect(
        page.locator('#panel-overview').getByText(/Not allowed: your gateway identity/),
      ).toBeVisible();
      await page.getByRole('tab', { name: 'Graphs' }).click();
      const panel = page.locator('#panel-graphs');
      await expect(panel.getByText('Not allowed (403)')).toBeVisible();
      await expect(panel.getByText(/needs the read role and a tenant/)).toBeVisible();
    } finally {
      await ui.close();
    }
  });
});
