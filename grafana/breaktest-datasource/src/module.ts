// Grafana supplies the shared React runtime and the SDK through its AMD loader.
declare function define(modules: string[], factory: (...modules: any[]) => object): void;
define(['react', '@grafana/data', '@grafana/runtime', '@grafana/ui'], (React, data, runtime, ui) => {
  const h = React.createElement;
  const row = { display: 'flex', gap: '12px', alignItems: 'end', flexWrap: 'wrap', marginBottom: '12px' };
  const field = (label: string, child: any) =>
    h('label', { style: { minWidth: 180, flex: 1 } }, h('div', { style: { marginBottom: 5 } }, label), child);
  const input = (value: string, change: (value: string) => void, placeholder = '', type = 'text') =>
    h(ui.Input, { value: value ?? '', type, placeholder, onChange: (e: any) => change(e.target.value) });
  const toggle = (label: string, checked: boolean, change: (v: boolean) => void) =>
    h(
      'label',
      { style: { display: 'flex', gap: 8, alignItems: 'center', marginBottom: 10 } },
      h('input', { type: 'checkbox', checked: !!checked, onChange: (e: any) => change(e.target.checked) }),
      label,
    );

  type Column = { name: string; type: string; nullable: boolean };
  type Summary = {
    intervals?: number[];
    intervals_us?: number[];
    fields?: string[];
    dimensions?: string[];
    field?: string;
    dimension?: string;
  };
  type Schema = {
    tables: Record<string, Column[]>;
    tags?: Record<string, string[]>;
    grouped_rollups?: Record<string, Summary>;
    aggregate_rollups?: Record<string, Summary>;
    rollups?: Record<string, Summary>;
  };

  function tagKeys(schema: Schema | undefined, table: string) {
    const grouped = schema?.grouped_rollups?.[table]?.dimensions || [];
    const legacy = schema?.rollups?.[table]?.dimension;
    return schema?.tags?.[table] || [...new Set(legacy ? [...grouped, legacy] : grouped)];
  }

  class DataSource extends runtime.DataSourceWithBackend {
    datasets: string[];
    runs: string[];
    constructor(settings: any) {
      super(settings);
      this.runs = (settings.jsonData.runs || '').split(',').map((s: string) => s.trim()).filter(Boolean);
      this.datasets = (settings.jsonData.datasets || '')
        .split(',')
        .map((s: string) => s.trim())
        .filter(Boolean);
    }
    getDefaultQuery() {
      return !this.datasets.length && this.runs.length
        ? { mode: 'runTags', run: this.runs[0], fields: ['p95_ms'] }
        : { operation: 'avg', fields: [], groupBy: [] };
    }
    async metricFindQuery(query: string | { query: string }, options?: any) {
      const text = typeof query === 'string' ? query : query.query;
      if (!text?.trim()) return [];
      const run = /^run_tag_values\(\s*([a-zA-Z0-9_-]+)\s*,\s*([^,)]+)\s*\)$/.exec(text.trim());
      if (run) {
        const tags = await this.getResource('run-tags/' + run[1]);
        const values: string[] = Object.prototype.hasOwnProperty.call(tags, run[2].trim()) ? tags[run[2].trim()] : [];
        return values.map((value) => ({ text: value, value }));
      }
      const match = /^(tag_keys|tag_values)\(\s*([a-z0-9_]+)\s*,\s*([a-z0-9_]+)\s*(?:,\s*([a-z0-9_]+)\s*)?\)$/.exec(text.trim());
      if (!match || (match[1] === 'tag_values') !== Boolean(match[4])) {
        throw new Error('Use tag_keys(dataset, table) or tag_values(dataset, table, tag)');
      }
      const [, , dataset, table, tag] = match;
      const range = tag && (options?.range ?? runtime.getTimeSrv().timeRange());
      const names: string[] = tag
        ? await this.getResource(['tag-values', dataset, table, tag, +range.from, +range.to].join('/'))
        : tagKeys(await this.getResource('schema/' + dataset), table);
      return names.map((value) => ({ text: value, value }));
    }
    applyTemplateVariables(q: any, scopedVars: any) {
      const expand = (s: string) => runtime.getTemplateSrv().replace(s, scopedVars, 'raw');
      return {
        ...q,
        tagFilters: q.tagFilters && Object.fromEntries(
          Object.entries(q.tagFilters as Record<string, string>).map(([k, v]) => [k, expand(v)]),
        ),
        legends: q.legends?.map(expand),
        filters: q.filters?.map(([name, op, value]: Filter) =>
          value === undefined ? [name, op] : [name, op, typeof value === 'string' ? expand(value) : value],
        ),
      };
    }
  }
  function ConfigEditor({ options: o, onOptionsChange: set }: any) {
    const patch = (json: object) => set({ ...o, jsonData: { ...o.jsonData, ...json } });
    return h(
      'div',
      null,
      h('h3', null, 'Connection'),
      h(
        'div',
        { style: row },
        field(
          'BreakTest DB URL',
          input(o.url, (v) => set({ ...o, url: v }), 'https://database.example.org'),
        ),
        field(
          'Allowed datasets',
          input(o.jsonData.datasets, (v) => patch({ datasets: v }), 'monitoring,wan_replay'),
        ),
      ),
      field(
        'Dataset read token',
        h(ui.SecretInput, {
          isConfigured: !!o.secureJsonFields?.token,
          value: o.secureJsonData?.token ?? '',
          onChange: (e: any) => set({ ...o, secureJsonData: { ...o.secureJsonData, token: e.target.value } }),
          onReset: () =>
            set({
              ...o,
              secureJsonFields: { ...o.secureJsonFields, token: false },
              secureJsonData: { ...o.secureJsonData, token: '' },
            }),
        }),
      ),
      h(
        'p',
        null,
        'Use BREAKTEST_DB_DATASET_READ_TOKEN for the dataset selected by BREAKTEST_DB_INFLUX_BUCKET. The first listed dataset is the default.',
      ),
      h('h3', null, 'Load-test runs'),
      field('Allowed run IDs', input(o.jsonData.runs, (v) => patch({ runs: v }), 'baseline,candidate')),
      field(
        'Run tag read token',
        h(ui.SecretInput, {
          isConfigured: !!o.secureJsonFields?.runToken,
          value: o.secureJsonData?.runToken ?? '',
          onChange: (e: any) => set({ ...o, secureJsonData: { ...o.secureJsonData, runToken: e.target.value } }),
          onReset: () => set({
            ...o,
            secureJsonFields: { ...o.secureJsonFields, runToken: false },
            secureJsonData: { ...o.secureJsonData, runToken: '' },
          }),
        }),
      ),
      h('p', null, 'Use BREAKTEST_DB_RUN_TAGS_READ_TOKEN and choose runs from BREAKTEST_DB_RUN_TAGS_READ_IDS.'),
      toggle('Request gzip compression from BreakTest DB', o.jsonData.compression, (v) => patch({ compression: v })),
      h('p', null, 'Small responses may be returned uncompressed. Check encoding and wireBytes in the frame metadata.'),
    );
  }

  type Measure = [string, string, number?];
  type Filter = [string, string, unknown?];
  const operations = [
    'avg',
    'min',
    'max',
    'count',
    'sum',
    'p50',
    'p90',
    'p95',
    'p99',
    'median',
    'percentile',
    'stddev',
    'increase',
    'counter_rate',
    'rate',
    'delta',
    'first',
    'last',
  ];
  const counters = ['positiveRate', 'dayIncrease', 'latestRate', 'dailySum'];
  const modes = ['aggregate', 'raw', 'rollup', 'gauge', ...counters];
  const presence = ['is_null', 'is_not_null'];
  function predicates(type: string) {
    const ops = ['eq', 'ne', 'in', 'not_in', ...presence];
    if (type === 'text') return [...ops, 'starts_with', 'not_starts_with', 'ends_with', 'regex'];
    if (/^(u?int|float|decimal)/.test(type)) return [...ops, 'gt', 'gte', 'lt', 'lte'];
    return ops;
  }
  function JSONInput({ value, placeholder, change, validate }: any) {
    const [draft, setDraft] = React.useState(null as string | null);
    const error = draft !== null;
    return h(
      'div',
      null,
      h(ui.Input, {
        value: draft ?? (value === undefined ? '' : JSON.stringify(value)),
        placeholder,
        onChange: (e: any) => {
          try {
            const next = JSON.parse(e.target.value || '[]');
            if (!validate(next)) throw Error();
            setDraft(null);
            change(next);
          } catch {
            setDraft(e.target.value);
          }
        },
      }),
      error && h('span', { role: 'alert' }, 'Invalid JSON value. The last valid value is still in use.'),
    );
  }
  const options = (values: string[]) => values.map((value) => ({ value, label: value }));
  const select = (value: string, values: string[], change: (v: string) => void, placeholder = 'Select') =>
    h(ui.Select, { value, options: options(values), placeholder, onChange: (x: any) => change(x.value) });
  const button = (label: string, action: () => void, disabled = false) =>
    h(ui.Button, { size: 'sm', type: 'button', variant: 'secondary', onClick: action, disabled }, label);
  const replaceAt = <T>(arr: T[], i: number, value: T) => arr.map((v, j) => (j === i ? value : v));
  const removeAt = <T>(arr: T[], i: number) => arr.filter((_, j) => j !== i);
  const scale: Record<string, number> = {
    timestamp_s: 1000,
    timestamp_ms: 1,
    timestamp_us: 0.001,
    timestamp_ns: 0.000001,
  };
  function intervals(summary: Summary, type: string) {
    return [
      ...(summary.intervals || []).map((t) => t * scale[type]),
      ...(summary.intervals_us || []).map((t) => t / 1000),
    ];
  }

  function Editor(props: any) {
    const { query: q, datasource: ds, onChange: set } = props;
    const native = q.mode === 'runTags' || (!q.mode && !ds.datasets.length && ds.runs.length > 0);
    return h(
      'div',
      null,
      ds.runs.length > 0 && ds.datasets.length > 0 &&
        field('Source', select(native ? 'Run' : 'Dataset', ['Dataset', 'Run'], (source) =>
          set({
            refId: q.refId, hide: q.hide,
            ...(source === 'Run'
              ? { mode: 'runTags', run: ds.runs[0], fields: ['p95_ms'] }
              : { mode: 'aggregate', dataset: ds.datasets[0] }),
          }))),
      h(native ? RunEditor : DatasetEditor, props),
    );
  }

  function RunEditor({ query: q, onChange: set, onRunQuery: run, datasource: ds }: any) {
    const id = q.run || ds.runs[0];
    const [tags, setTags] = React.useState({} as Record<string, string[]>);
    const [error, setError] = React.useState('');
    const patch = (change: object) => set({ ...q, mode: 'runTags', run: id, ...change });
    React.useEffect(() => {
      let active = true;
      setTags({});
      setError('');
      if (!id) return;
      ds.getResource('run-tags/' + encodeURIComponent(id)).then(
        (result: Record<string, string[]>) => { if (active) setTags(result); },
        () => { if (active) setError('Cannot read run tags. Check the allowed runs and run token.'); },
      );
      return () => { active = false; };
    }, [ds, id]);
    const filters = q.tagFilters || {};
    const keys = Object.keys(tags);
    const selected = (xs: any[]) => xs.map((x) => x.value);
    return h(
      'div',
      null,
      error && h('p', { role: 'alert' }, error),
      h('div', { style: row },
        field('Run', select(id, ds.runs, (run) => patch({ run, groupBy: [], tagFilters: {} }))),
        field('Measures', h(ui.MultiSelect, {
          options: options(['count', 'errors', 'avg_ms', 'p95_ms', 'p99_ms']),
          value: q.fields || [], placeholder: 'All measures',
          onChange: (xs: any[]) => patch({ fields: selected(xs) }),
        })),
        field('Group by tag', h(ui.MultiSelect, {
          options: options(keys), value: q.groupBy || [], placeholder: 'All requests',
          onChange: (xs: any[]) => patch({ groupBy: selected(xs) }),
        })),
      ),
      h('div', { style: row },
        field('Filter by tag', h(ui.MultiSelect, {
          options: options(keys), value: Object.keys(filters),
          onChange: (xs: any[]) => patch({ tagFilters: Object.fromEntries(
            selected(xs).map((k) => [k, filters[k] ?? tags[k]?.[0] ?? '']),
          ) }),
        })),
        ...Object.keys(filters).map((key) => field(key, h(ui.Select, {
          value: filters[key], options: options(tags[key] || []), allowCustomValue: true,
          onChange: (v: any) => patch({ tagFilters: { ...filters, [key]: v.value } }),
        }))),
      ),
      h(ui.Button, { type: 'button', size: 'sm', onClick: run, disabled: !q.run || !!error }, 'Run query'),
    );
  }

  function DatasetEditor({ query: q, onChange: set, onRunQuery: run, datasource: ds }: any) {
    const patch = (delta: object) => set({ ...q, ...delta });
    const dataset = q.dataset || ds.datasets[0];
    const [schema, setSchema] = React.useState(null as Schema | null);
    const [error, setError] = React.useState('');
    React.useEffect(() => {
      let active = true;
      setSchema(null);
      setError('');
      if (!dataset) {
        setError('Configure an allowed dataset in the datasource settings.');
        return;
      }
      ds.getResource('schema/' + encodeURIComponent(dataset)).then(
        (s: Schema) => {
          if (active) setSchema(s);
        },
        () => {
          if (active) setError('Cannot read the dataset schema. Check the dataset and token with Save & test.');
        },
      );
      return () => {
        active = false;
      };
    }, [ds, dataset]);

    const mode = q.mode || 'aggregate';
    const counter = counters.includes(mode);
    const series = mode === 'aggregate' || mode === 'gauge';
    const columns: Column[] = schema?.tables[q.table] || [];
    const type = columns[0]?.type;
    const values = columns.slice(1);
    const numeric = values.filter((c) => /^(u?int|float)/.test(c.type)).map((c) => c.name);
    const dimensions = values.filter((c) => /^(u?int|text|uuid|boolean)/.test(c.type)).map((c) => c.name);
    const tags = new Set(tagKeys(schema, q.table));
    const columnOptions = (names: string[]) =>
      names.map((value) => ({ value, label: tags.has(value) ? value + ' (tag)' : value }));
    const filters: Filter[] = q.filters || [];
    const legends: string[] = q.legends || [];
    const measures: Measure[] =
      q.aggregates ?? (q.fields || []).map((name: string) => [mode === 'gauge' ? 'last' : q.operation || 'avg', name]);
    const summaries: Summary[] = [schema?.grouped_rollups?.[q.table], schema?.aggregate_rollups?.[q.table]].filter(
      Boolean,
    );
    const legacy = schema?.rollups?.[q.table];
    const widths = legacy ? intervals(legacy, type).filter(Number.isSafeInteger) : [];
    const reset = {
      columns: [],
      orderBy: [],
      offset: undefined,
      limit: undefined,
      calculate: undefined,
      compare: undefined,
      fields: [],
      aggregates: undefined,
      filters: [],
      groupBy: [],
      legends: [],
      aliases: undefined,
      origin: undefined,
      intervalMsOverride: 0,
    };
    function editMeasures(aggregates: Measure[], legendsOverride = legends) {
      patch({ aggregates, legends: legendsOverride, fields: undefined, operation: undefined });
    }
    function editFilter(i: number, next: Filter) {
      patch({ filters: replaceAt(filters, i, next) });
    }
    const filterable = series || mode === 'raw';
    const invalid =
      !!error ||
      (filterable &&
        filters.some(([f, op, v]) => !f || (['in', 'not_in'].includes(op) && (!Array.isArray(v) || !v.length)))) ||
      !type ||
      (series &&
        (!measures.length ||
          measures.some(
            ([op, f, rank]) =>
              !f || (op === 'percentile' && (rank === undefined || !Number.isInteger(rank) || rank < 0 || rank > 100)),
          ))) ||
      (mode === 'rollup' && !widths.includes(q.intervalMsOverride)) ||
      (counter && type !== 'timestamp_us');
    return h(
      'div',
      null,
      h(
        'div',
        { style: row },
        field(
          'Dataset',
          select(dataset, ds.datasets, (v) => patch({ ...reset, dataset: v, table: '' })),
        ),
        field(
          'Table',
          select(
            q.table,
            Object.keys(schema?.tables || {}),
            (v) =>
              patch({
                ...reset,
                table: v,
                intervalMsOverride:
                  mode === 'rollup' && schema?.rollups?.[v]
                    ? intervals(schema.rollups[v], schema.tables[v][0].type).find(Number.isSafeInteger) || 0
                    : 0,
              }),
            schema ? 'Choose table' : 'Loading…',
          ),
        ),
        field(
          'Mode',
          select(mode, modes, (v) => {
            const delta: any = { mode: v };
            if (v === 'gauge') {
              delta.aggregates = measures.filter(([, f]) => numeric.includes(f)).map(([, f]) => ['last', f]);
            }
            if (v === 'rollup') delta.intervalMsOverride = widths[0] || 0;
            else if (mode === 'rollup') delta.intervalMsOverride = 0;
            patch(delta);
          }),
        ),
      ),
      error && h('p', { role: 'alert' }, error),
      type && h('p', null, type + ' · ' + values.length + ' fields'),
      mode === 'raw' &&
        type &&
        h(
          'div',
          { style: row },
          field(
            'Columns',
            h(ui.MultiSelect, {
              options: options(columns.map((c) => c.name)),
              value: q.columns || [],
              placeholder: 'All columns',
              onChange: (xs: any[]) => patch({ columns: xs.map((x) => x.value) }),
            }),
          ),
          field(
            'Sort by',
            select(
              q.orderBy?.[0] || 'time',
              columns.filter((c) => !['binary', 'json'].includes(c.type)).map((c) => c.name),
              (v) => patch({ orderBy: [v, q.orderBy?.[1] || 'asc'] }),
            ),
          ),
          field(
            'Direction',
            select(q.orderBy?.[1] || 'asc', ['asc', 'desc'], (v) => patch({ orderBy: [q.orderBy?.[0] || 'time', v] })),
          ),
          field(
            'Limit',
            input(q.limit ?? '', (v) => patch({ limit: v ? Number(v) : undefined }), '100000', 'number'),
          ),
          field(
            'Offset',
            input(q.offset ?? '', (v) => patch({ offset: v ? Number(v) : undefined }), '0', 'number'),
          ),
        ),
      mode === 'rollup' &&
        type &&
        (widths.length
          ? h(
              'div',
              { style: row },
              field(
                'Stored interval in ms',
                select(String(q.intervalMsOverride || ''), widths.map(String), (v) =>
                  patch({ intervalMsOverride: Number(v) }),
                ),
              ),
              h('p', null, 'Count, sum, min, max and average of ' + legacy.field + ' by ' + legacy.dimension),
            )
          : h(
              'p',
              null,
              'No per-dimension rollup with a whole millisecond interval. Use aggregate for automatic grouped rollups.',
            )),
      counter &&
        h('p', null, 'Requires a dedicated timestamp_us, rx, tx counter table. Daily history uses Europe/Amsterdam.'),
      series &&
        type &&
        h(
          'div',
          null,
          ...measures.map(([op, name, rank], i) => {
            const allowed = op === 'count' ? ['*', ...columns.map((c) => c.name)] : numeric;
            return h(
              'div',
              { style: row, key: i },
              mode !== 'gauge' &&
                field(
                  'Operation',
                  select(op, operations, (v) => {
                    const pair: Measure = [v, v === 'count' || numeric.includes(name) ? name : ''];
                    if (v === 'percentile') pair.push(95);
                    editMeasures(replaceAt(measures, i, pair));
                  }),
                ),
              op === 'percentile' &&
                field(
                  'Percentile (0–100)',
                  input(
                    String(rank ?? 95),
                    (v) => editMeasures(replaceAt(measures, i, [op, name, Number(v)])),
                    '95',
                    'number',
                  ),
                ),
              field(
                mode === 'gauge' ? 'Last value' : 'Field',
                select(name, allowed, (v) =>
                  editMeasures(replaceAt(measures, i, op === 'percentile' ? [op, v, rank] : [op, v])),
                ),
              ),
              field(
                'Legend',
                input(
                  legends[i],
                  (v) => {
                    const next = measures.map((_, j) => (j === i ? v : legends[j] || ''));
                    patch({ legends: next });
                  },
                  '{{group}}',
                ),
              ),
              button('Remove', () => editMeasures(removeAt(measures, i), removeAt(legends, i))),
            );
          }),
          h(
            'div',
            { style: row },
            button(
              'Add measure',
              () => editMeasures([...measures, [mode === 'gauge' ? 'last' : 'avg', '']]),
              measures.length >= 64,
            ),
            field(
              'Group by',
              h(ui.MultiSelect, {
                options: columnOptions(dimensions),
                value: q.groupBy || [],
                placeholder: 'All rows',
                onChange: (xs: any[]) => patch({ groupBy: xs.map((x) => x.value) }),
              }),
            ),
          ),
          measures.some(([op]) => ['counter_rate', 'increase'].includes(op)) &&
            h('p', null, 'Group by every dimension that identifies a counter. A decrease counts as a reset.'),
        ),
      filterable &&
        type &&
        h(
          'div',
          null,
          ...filters.map(([name, op, value], i) => {
            const kind = values.find((c) => c.name === name)?.type || '';
            const typed = /^(u?int|float|boolean|json)/.test(kind);
            const list = op === 'in' || op === 'not_in';
            function condition(next: string) {
              if (presence.includes(next)) return editFilter(i, [name, next]);
              if (['in', 'not_in'].includes(next))
                return editFilter(i, [name, next, Array.isArray(value) ? value : []]);
              const fallback = typed ? (kind === 'boolean' ? false : 0) : '';
              editFilter(i, [name, next, Array.isArray(value) ? fallback : (value ?? fallback)]);
            }
            return h(
              'div',
              { style: row, key: i },
              field(
                'Filter column',
                h(ui.Select, {
                  value: name,
                  options: columnOptions(values.map((c) => c.name)),
                  onChange: ({ value: v }: { value: string }) =>
                    editFilter(
                      i,
                      values.find((c) => c.name === v)?.type === 'text' ? [v, 'eq', ''] : [v, 'is_not_null'],
                    ),
                }),
              ),
              field('Condition', select(op, predicates(kind), condition)),
              !presence.includes(op) &&
                field(
                  list ? 'Values (JSON array)' : 'Value (' + kind + ')',
                  list || typed
                    ? h(JSONInput, {
                        key: name + op,
                        value,
                        placeholder: list ? '["web","db"]' : '0',
                        validate: (v: unknown) =>
                          list
                            ? Array.isArray(v) && v.length > 0
                            : kind === 'json' || typeof v === (kind === 'boolean' ? 'boolean' : 'number'),
                        change: (v: unknown) => editFilter(i, [name, op, v]),
                      })
                    : input(String(value ?? ''), (v) => editFilter(i, [name, op, v]), 'web or $host'),
                ),
              button('Remove filter', () => patch({ filters: removeAt(filters, i) })),
            );
          }),
          h(
            'div',
            { style: row },
            button('Add filter', () => patch({ filters: [...filters, ['', 'is_not_null']] }), filters.length >= 32),
          ),
        ),
      series &&
        type &&
        h(
          'div',
          null,
          mode === 'aggregate' &&
            h(
              'div',
              { style: row },
              field(
                'Fill gaps',
                select(q.fill || 'none', ['none', 'null', 'zero', 'previous', 'linear'], (v) => patch({ fill: v })),
              ),
              field(
                'Compare shift',
                input(q.compare?.shift || '', (v) => patch({ compare: v ? { shift: v } : undefined }), '-1h or -1d'),
              ),
              field(
                'Calculations (JSON array)',
                h(JSONInput, {
                  key: dataset + q.table,
                  value: q.calculate,
                  placeholder: '[["error_pct","sum_failed","%","count_all"]]',
                  validate: (v: unknown) =>
                    Array.isArray(v) && v.every((item) => Array.isArray(item) && item.length === 4),
                  change: (v: unknown) => patch({ calculate: v }),
                }),
              ),
            ),
          ...summaries.map((s, i) =>
            h(
              'p',
              { key: i },
              'Rollups · ' +
                intervals(s, type).join(', ') +
                ' ms · ' +
                s.fields?.join(', ') +
                (s.dimensions ? ' by ' + s.dimensions.join(', ') : ''),
            ),
          ),
          toggle('Show 100 minus the value', q.complement, (v) => patch({ complement: v })),
          h(
            'details',
            null,
            h('summary', null, 'Query options'),
            field(
              'Bucket origin in table ticks',
              input(q.origin ?? '', (v) => patch({ origin: v === '' ? undefined : Number(v) }), '0', 'number'),
            ),
            toggle('Allow automatic rollups', q.useRollups !== false, (v) => patch({ useRollups: v })),
            toggle('Include query plan in frame metadata', q.explain, (v) => patch({ explain: v })),
            toggle('Include server timings in frame metadata', q.profile, (v) => patch({ profile: v })),
          ),
        ),
      (mode === 'aggregate' || counter) &&
        h(
          'div',
          { style: row },
          (mode === 'aggregate' || mode === 'positiveRate') &&
            field(
              'Interval in ms',
              input(q.intervalMsOverride || '', (v) => patch({ intervalMsOverride: Number(v) }), 'Auto', 'number'),
            ),
          counter &&
            field(
              'Legends',
              input(legends.join(','), (v) => patch({ legends: v.split(',') }), 'Download,Upload'),
            ),
        ),
      h(ui.Button, { onClick: () => run(), disabled: invalid, size: 'sm', type: 'button' }, 'Run query'),
    );
  }
  return { plugin: new data.DataSourcePlugin(DataSource).setConfigEditor(ConfigEditor).setQueryEditor(Editor) };
});
