import { render, screen, waitFor, within } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { describe, expect, it, vi } from 'vitest';
import type { ConsoleApi, Failure, GraphQuery, Result } from '../../src/api/endpoints';
import type { GraphPage, GraphResource } from '../../src/api/decode';
import { INITIAL_OVERVIEW } from '../../src/state/overview';
import { GRAPH_PAGE, GraphsPage } from '../../src/ui/GraphsPage';
import { attentionItems } from '../../src/ui/OverviewPage';
import { failed, fakeApi, graph, GRAPH_ID, ok } from '../helpers';

const SECOND = 'g_1c2d3e4f-5a6b-4c7d-8e9f-0a1b2c3d4e5f';

const serverError = (status: number, code: string, message = 'refused'): Failure => ({
  kind: 'server-error',
  status,
  error: { code, known: true, message },
});

function renderPage(api: ConsoleApi, active = true) {
  return render(<GraphsPage api={api} active={active} />);
}

describe('Graphs page', () => {
  it('loads nothing until it is first shown', async () => {
    const api = fakeApi();
    const view = renderPage(api, false);
    await Promise.resolve();
    expect(api.listGraphs).not.toHaveBeenCalled();
    view.rerender(<GraphsPage api={api} active />);
    expect(await screen.findByText('billing')).toBeInTheDocument();
    view.rerender(<GraphsPage api={api} active={false} />);
    view.rerender(<GraphsPage api={api} active />);
    expect(api.listGraphs).toHaveBeenCalledTimes(1);
  });

  it('lists graphs read-only and pages with the server cursor', async () => {
    const user = userEvent.setup();
    const listGraphs = vi.fn(async (params: GraphQuery): Promise<Result<GraphPage>> =>
      params.after === undefined
        ? ok({ graphs: [graph()], nextAfter: GRAPH_ID })
        : ok({
            graphs: [graph({ id: SECOND, name: null, status: 'loading', environment: null })],
            nextAfter: null,
          }),
    );
    renderPage(fakeApi({ listGraphs }));
    expect(await screen.findByText('billing')).toBeInTheDocument();
    expect(screen.getByText(GRAPH_ID)).toBeInTheDocument();
    expect(screen.getByText('Active')).toBeInTheDocument();
    expect(screen.getByText(/Read-only/)).toBeInTheDocument();
    expect(screen.queryByRole('button', { name: /create|delete|new graph/i })).toBeNull();
    expect(listGraphs).toHaveBeenLastCalledWith({ after: undefined, limit: GRAPH_PAGE });

    await user.click(screen.getByRole('button', { name: `Load ${GRAPH_PAGE} more` }));
    expect(await screen.findByText('End of list')).toBeInTheDocument();
    expect(listGraphs).toHaveBeenLastCalledWith({ after: GRAPH_ID, limit: GRAPH_PAGE });
    expect(screen.getByText('unnamed')).toBeInTheDocument();
    expect(screen.getByText('Loading')).toBeInTheDocument();
    expect(screen.getByText('2 loaded')).toBeInTheDocument();

    await user.click(screen.getByRole('button', { name: 'Reload graphs' }));
    await waitFor(() => expect(screen.getByText('1 loaded')).toBeInTheDocument());
    expect(listGraphs).toHaveBeenLastCalledWith({ after: undefined, limit: GRAPH_PAGE });
  });

  it('shows an empty tenant', async () => {
    renderPage(fakeApi({ listGraphs: vi.fn(async () => ok({ graphs: [], nextAfter: null })) }));
    expect(await screen.findByText(/your tenant owns no graph resources/)).toBeInTheDocument();
  });

  it('reads the selected graph again and renders server text as text', async () => {
    const user = userEvent.setup();
    const getGraph = vi.fn(async (id: string): Promise<Result<GraphResource>> =>
      ok(
        graph({
          id,
          tenant: 'acme',
          revision: '18446744073709551616',
          description: '<img src=x onerror=alert(1)>',
          metadata: [['team', 'payments']],
        }),
      ),
    );
    renderPage(fakeApi({ getGraph }));
    await user.click(await screen.findByRole('button', { name: 'Graph billing' }));
    const detail = await screen.findByRole('region', { name: `Graph ${GRAPH_ID}` });
    expect(await within(detail).findByText('18446744073709551616')).toBeInTheDocument();
    expect(within(detail).getByText('<img src=x onerror=alert(1)>')).toBeInTheDocument();
    expect(document.querySelector('img')).toBeNull();
    expect(within(detail).getByText('acme')).toBeInTheDocument();
    expect(within(detail).getByText('payments')).toBeInTheDocument();
    expect(within(detail).getByText(/per-graph data routes/)).toBeInTheDocument();
    expect(getGraph).toHaveBeenCalledWith(GRAPH_ID, expect.any(AbortSignal));
    await user.click(within(detail).getByRole('button', { name: 'Close detail' }));
    expect(screen.queryByRole('region', { name: `Graph ${GRAPH_ID}` })).toBeNull();
  });

  it('shows a local graph without metadata and a failed detail read', async () => {
    const user = userEvent.setup();
    const getGraph = vi
      .fn<ConsoleApi['getGraph']>()
      .mockResolvedValueOnce(ok(graph({ metadata: [], engine: null, mode: null })))
      .mockResolvedValueOnce(failed(serverError(404, 'graph_not_found', 'graph not found')));
    renderPage(fakeApi({ getGraph }));
    const select = await screen.findByRole('button', { name: 'Graph billing' });
    await user.click(select);
    const detail = await screen.findByRole('region', { name: `Graph ${GRAPH_ID}` });
    expect(await within(detail).findByText('No metadata.')).toBeInTheDocument();
    expect(within(detail).getByText('local (no authentication)')).toBeInTheDocument();
    await user.click(within(detail).getByRole('button', { name: 'Close detail' }));
    await user.click(select);
    expect(await screen.findByText(/No such graph is visible/)).toBeInTheDocument();
  });

  it('explains 401 unauthenticated', async () => {
    renderPage(
      fakeApi({
        listGraphs: vi.fn(async () =>
          failed<GraphPage>(
            serverError(401, 'unauthenticated', 'missing or invalid gateway identity'),
          ),
        ),
      }),
    );
    expect(await screen.findByText('Not authenticated (401)')).toBeInTheDocument();
    expect(screen.getByText(/authenticating gateway/)).toBeInTheDocument();
    expect(screen.getByText('missing or invalid gateway identity')).toBeInTheDocument();
  });

  it('explains 403 forbidden, including the tenant requirement', async () => {
    renderPage(
      fakeApi({ listGraphs: vi.fn(async () => failed<GraphPage>(serverError(403, 'forbidden'))) }),
    );
    expect(await screen.findByText('Not allowed (403)')).toBeInTheDocument();
    expect(screen.getByText(/needs the/)).toHaveTextContent(
      'Listing graphs needs the read role and a tenant (X-Knotrel-Auth-Tenant) set by the gateway.',
    );
  });

  it('explains a server without graph resources', async () => {
    renderPage(
      fakeApi({
        listGraphs: vi.fn(async () => failed<GraphPage>({ kind: 'http', status: 404 })),
      }),
    );
    expect(await screen.findByText(/Graph resources need server 1.3 or later/)).toBeInTheDocument();
  });
});

describe('Graphs page in cluster mode', () => {
  it('shows the owner named by a 421 answer as text', async () => {
    const failure: Failure = {
      kind: 'server-error',
      status: 421,
      error: {
        code: 'graph_not_owned',
        known: true,
        message: 'owned elsewhere',
        owner: { node: 'n2', url: 'https://n2.example:8080', epoch: '18446744073709551615' },
      },
    };
    renderPage(fakeApi({ listGraphs: vi.fn(async () => failed(failure)) }));
    expect(await screen.findByText('Server error 421')).toBeInTheDocument();
    expect(screen.getByText(/Another cluster node owns this graph/)).toBeInTheDocument();
    expect(screen.getByText('n2')).toBeInTheDocument();
    expect(screen.getByText('https://n2.example:8080')).toBeInTheDocument();
    expect(screen.getByText('18446744073709551615')).toBeInTheDocument();
    expect(screen.getByText(/use a console or client connected to that node/)).toBeInTheDocument();
    expect(screen.queryByRole('link', { name: /n2\.example/ })).toBeNull();
  });
});

describe('Overview with gateway identity', () => {
  const metrics = { availability: 'unknown' } as Parameters<typeof attentionItems>[1];
  const now = new Date('2026-11-20T10:00:00Z');

  it('reports 401 and 403 responses as attention items', () => {
    const items = attentionItems(
      {
        ...INITIAL_OVERVIEW,
        health: failed(serverError(401, 'unauthenticated')),
        ready: failed(serverError(403, 'forbidden')),
      },
      metrics,
      now,
    );
    expect(items.map((i) => i.severity)).toEqual(expect.arrayContaining(['critical', 'warning']));
    expect(items.some((i) => i.text.startsWith('Not authenticated'))).toBe(true);
    expect(items.some((i) => i.text.startsWith('Not allowed'))).toBe(true);
  });

  it('reports nothing about authentication otherwise', () => {
    const items = attentionItems(
      { ...INITIAL_OVERVIEW, health: failed({ kind: 'http', status: 500 }) },
      metrics,
      now,
    );
    expect(items.some((i) => /Not (authenticated|allowed)/.test(i.text))).toBe(false);
  });
});
