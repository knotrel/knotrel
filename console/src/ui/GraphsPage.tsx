/**
 * Graphs: a read-only, cursor-paged list of the graph resources (`GET
 * /v1/graphs`, experimental, new in 1.3) owned by the caller's tenant, and the
 * record of one selected graph (`GET /v1/graphs/{graph_id}`).
 *
 * The console gateway forwards only these two read routes: creating, changing
 * and deleting graphs is not possible from the console. Per-graph data browsing
 * needs per-graph data routes, which the server does not offer yet; the data
 * browser keeps acting on the default graph.
 */
import { useCallback, useEffect, useRef, useState } from 'react';
import type { ConsoleApi, Failure, Result } from '../api/endpoints';
import type { GraphResource } from '../api/decode';
import { authProblem } from '../domain/errors';
import { appendPage, emptyListing, failPage, loading, type Listing } from '../state/listing';
import { Exact, FailureView, Field, Time } from './components';
import { IconButton, InfoTip, StateDot } from './widgets';

/** Graphs requested per page (the server allows 1 to 100). */
export const GRAPH_PAGE = 50;
/** Most graph rows kept in one listing. */
export const GRAPH_CAP = 1000;

const STATUS_TONES: Record<GraphResource['status'], 'ok' | 'warning'> = {
  active: 'ok',
  loading: 'warning',
  failed: 'warning',
  deleting: 'warning',
};

const STATUS_LABELS: Record<GraphResource['status'], string> = {
  active: 'Active',
  loading: 'Loading',
  failed: 'Failed',
  deleting: 'Deleting',
};

/** True when the failure means the server has no graph resource routes. */
function routesMissing(failure: Failure): boolean {
  return failure.kind === 'http' && failure.status === 404;
}

/** Explains a failure of the graph routes in the terms of this page. */
function GraphFailure({ failure }: { failure: Failure }) {
  const problem = authProblem(failure);
  return (
    <>
      <FailureView failure={failure} />
      {routesMissing(failure) && (
        <p className="note" role="note">
          Graph resources need server 1.3 or later, and a console gateway that forwards{' '}
          <code>GET /v1/graphs</code>.
        </p>
      )}
      {problem === 'forbidden' && (
        <p className="note" role="note">
          Listing graphs needs the <code>read</code> role and a tenant (
          <code>X-Knotrel-Auth-Tenant</code>) set by the gateway.
        </p>
      )}
    </>
  );
}

/** The record of one graph, read again when selected. */
function GraphDetail({ api, id, onClose }: { api: ConsoleApi; id: string; onClose: () => void }) {
  const [result, setResult] = useState<Result<GraphResource>>();
  useEffect(() => {
    const controller = new AbortController();
    void api.getGraph(id, controller.signal).then((next) => {
      if (!controller.signal.aborted) setResult(next);
    });
    return () => controller.abort();
  }, [api, id]);
  const loaded = result?.ok ? result : undefined;
  const graph = loaded?.value;
  return (
    <section className="detail" aria-label={`Graph ${id}`}>
      <div className="detail-head">
        <span className="kicker">Graph</span>
        <div className="detail-tools">
          <IconButton icon="close" label="Close detail" onClick={onClose} />
        </div>
      </div>
      <h2>{graph ? (graph.name ?? 'Unnamed graph') : id}</h2>
      {!result && (
        <p className="empty-hint" role="status">
          Loading…
        </p>
      )}
      {result && !result.ok && <GraphFailure failure={result.failure} />}
      {graph && loaded && (
        <>
          <dl>
            <Field label="ID">
              <Exact value={graph.id} />
            </Field>
            <Field label="Status">
              <StateDot tone={STATUS_TONES[graph.status]}>{STATUS_LABELS[graph.status]}</StateDot>
            </Field>
            <Field label="Tenant">
              {graph.tenant === null ? 'local (no authentication)' : <Exact value={graph.tenant} />}
            </Field>
            <Field label="Description">
              {graph.description === null ? (
                '—'
              ) : (
                <span className="server-text">{graph.description}</span>
              )}
            </Field>
            <Field label="Environment">
              {graph.environment === null ? '—' : <Exact value={graph.environment} />}
            </Field>
            <Field label="Engine">{graph.engine ?? '—'}</Field>
            <Field label="Mode">{graph.mode ?? '—'}</Field>
            <Field label="Created">
              <Exact value={graph.createdAt} />
            </Field>
            <Field label="Record revision">
              <Exact value={graph.revision} />
            </Field>
          </dl>
          <h3>Metadata</h3>
          {graph.metadata.length === 0 ? (
            <p className="note">No metadata.</p>
          ) : (
            <dl>
              {graph.metadata.map(([key, value]) => (
                <Field key={key} label={key}>
                  <span className="server-text">{value}</span>
                </Field>
              ))}
            </dl>
          )}
          <p className="note">
            Read at <Time date={loaded.receivedAt} />. Graph resources are read-only in the console;
            browsing a graph&apos;s nodes and edges needs per-graph data routes, which the server
            does not offer yet.
          </p>
        </>
      )}
    </section>
  );
}

/** The graphs page. Loads its first page when it is first shown. */
export function GraphsPage({ api, active }: { api: ConsoleApi; active: boolean }) {
  const [graphs, setGraphs] = useState<Listing<GraphResource, string>>(emptyListing);
  const [selected, setSelected] = useState<string>();
  const request = useRef(0);
  const started = useRef(false);

  const load = useCallback(
    async (listing: Listing<GraphResource, string>) => {
      const id = ++request.current;
      // Loaders may start from an effect: publish state only after a microtask.
      await Promise.resolve();
      if (id !== request.current) return;
      const current = loading(listing);
      setGraphs(current);
      const result = await api.listGraphs({
        after: current.next ?? undefined,
        limit: GRAPH_PAGE,
      });
      if (id !== request.current) return;
      setGraphs(
        result.ok
          ? appendPage(
              current,
              result.value.graphs,
              result.value.nextAfter,
              result.metadata,
              result.receivedAt,
              GRAPH_CAP,
            )
          : failPage(current, result.failure),
      );
    },
    [api],
  );

  useEffect(() => {
    if (active && !started.current) {
      started.current = true;
      void load(emptyListing());
    }
  }, [active, load]);

  return (
    <div className="page">
      <section className="card" aria-labelledby="graphs-title">
        <header className="card-head">
          <h2 id="graphs-title">Graphs</h2>
          <InfoTip label="About graph resources">
            Graph resources are experimental (server 1.3). The list shows the graphs owned by your
            tenant, ordered by identifier, {GRAPH_PAGE} per page; pages are read one at a time and
            are not a snapshot. The default graph, which the other pages act on, is not a graph
            resource and is never listed. In cluster mode (experimental, server 1.5) any node lists
            the tenant's graphs of the whole cluster, and the status is the owner node's own value
            only on that node: elsewhere it shows loading or active.
          </InfoTip>
          <span className="toolbar-end">
            {graphs.loadedAt && (
              <span className="note">
                Updated <Time date={graphs.loadedAt} />
              </span>
            )}
            <IconButton
              icon="reload"
              label="Reload graphs"
              onClick={() => void load(emptyListing())}
              disabled={graphs.status === 'loading'}
            />
          </span>
        </header>
        <p className="note">
          Read-only: creating, changing and deleting graphs is not available through the console.
        </p>
        {graphs.failure && <GraphFailure failure={graphs.failure} />}
        {graphs.status === 'loading' && graphs.pages === 0 && (
          <p className="empty-hint" role="status">
            Loading…
          </p>
        )}
        {graphs.rows.length === 0 && graphs.status === 'ready' && (
          <p className="empty-hint">No graphs: your tenant owns no graph resources.</p>
        )}
        {graphs.rows.length > 0 && (
          <table className="list grid">
            <caption className="visually-hidden">Graphs</caption>
            <thead>
              <tr>
                <th scope="col">Name</th>
                <th scope="col">ID</th>
                <th scope="col">Status</th>
                <th scope="col">Environment</th>
                <th scope="col">Engine</th>
                <th scope="col">Created</th>
              </tr>
            </thead>
            <tbody>
              {graphs.rows.map((row) => (
                <tr
                  key={row.id}
                  aria-selected={selected === row.id}
                  className={selected === row.id ? 'selected' : undefined}
                >
                  <td>
                    <button
                      type="button"
                      className="row-select"
                      aria-label={`Graph ${row.name ?? row.id}`}
                      onClick={() => setSelected(row.id)}
                    >
                      {row.name === null ? (
                        <em>unnamed</em>
                      ) : (
                        <span className="server-text">{row.name}</span>
                      )}
                    </button>
                  </td>
                  <td>
                    <Exact value={row.id} />
                  </td>
                  <td>
                    <StateDot tone={STATUS_TONES[row.status]}>{STATUS_LABELS[row.status]}</StateDot>
                  </td>
                  <td>{row.environment ?? '—'}</td>
                  <td>{row.engine ?? '—'}</td>
                  <td>
                    <Exact value={row.createdAt} />
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        )}
        {graphs.rows.length > 0 && (
          <footer className="list-foot">
            <span aria-live="polite">{graphs.rows.length} loaded</span>
            {graphs.truncated ? (
              <span className="note">First {GRAPH_CAP} graphs only.</span>
            ) : graphs.next === null ? (
              <span className="note">End of list</span>
            ) : null}
            {graphs.next !== null && graphs.next !== undefined && !graphs.truncated && (
              <button
                type="button"
                className="push"
                disabled={graphs.status === 'loading'}
                onClick={() => void load(graphs)}
              >
                {graphs.status === 'loading' ? 'Loading…' : `Load ${GRAPH_PAGE} more`}
              </button>
            )}
          </footer>
        )}
      </section>
      {selected !== undefined && (
        <div className="card">
          <GraphDetail
            key={selected}
            api={api}
            id={selected}
            onClose={() => setSelected(undefined)}
          />
        </div>
      )}
    </div>
  );
}
