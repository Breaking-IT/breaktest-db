// Exercise the compiled AMD module with Grafana's runtime interfaces stubbed.
import { strict as assert } from 'node:assert';
import { readFileSync } from 'node:fs';
import { runInNewContext } from 'node:vm';

let DataSource;
class Plugin {
  constructor(source) { DataSource = source; }
  setConfigEditor() { return this; }
  setQueryEditor() { return this; }
}
const runtime = {
  DataSourceWithBackend: class {
    async getResource(path) {
      switch (path) {
        case 'schema/unifi':
          return { tags: { ports: ['port'] }, grouped_rollups: { clients: { dimensions: ['device'] } } };
        case 'tag-values/unifi/ports/port/10/20':
          return ['1','2'];
        case 'run-tags/run-A':
          return { service: ['payment'] };
        default:
          throw new Error('unexpected resource ' + path);
      }
    }
  },
  getTemplateSrv: () => ({ replace: (value) => value === '$service' ? 'payment' : value }),
};
runInNewContext(readFileSync('dist/module.js', 'utf8'), {
  define: (_, build) => build({}, { DataSourcePlugin: Plugin }, runtime, {}),
});
const ds = new DataSource({ jsonData: { runs: 'run-A' } });
assert.equal(ds.getDefaultQuery().mode, 'runTags');
for (const [query, expected] of [
  ['tag_keys(unifi, ports)', 'port'],
  ['tag_keys(unifi, clients)', 'device'],
  ['tag_values(unifi, ports, port)', '1,2'],
  ['run_tag_values(run-A, service)', 'payment'],
]) {
  const values = await ds.metricFindQuery(query, { range: { from: 10, to: 20 } });
  assert.equal(values.map((v) => v.text).join(','), expected);
}
await assert.rejects(ds.metricFindQuery('tag_values(unifi, ports)'), /Use tag_keys/);
assert.equal(ds.applyTemplateVariables({ tagFilters: { service: '$service' } }).tagFilters.service, 'payment');
