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

// Mimic the Grafana formatter callback. Preserve a single literal containing
// punctuation and use the panel's local scoped variable when repeating it.
runtime.getTemplateSrv = () => ({
  replace: (key, vars, format) => {
    const value = vars?.[key]?.value;
    if (!value) return key;
    return typeof format === 'function' ? format(value) : String(value);
  },
});
const scopedVars = { '$service': { value: ['mobile,west', 'checkout'] }, '$env': { value: 'blue' } };
const requests = [];
ds.postResource = async (path, body) => {
  requests.push([path, JSON.parse(JSON.stringify(body))]);
  return path.startsWith('run-tags') ? { device: ['tablet'] } : ['3'];
};
const opts = { range: { from: 10, to: 20 }, scopedVars };
const devices = await ds.metricFindQuery('run_tag_values(run-A, device, service=$service, env=$env)', opts);
assert.equal(devices[0].value, 'tablet');
const ports = await ds.metricFindQuery('tag_values(unifi, ports, port, device=$service)', opts);
assert.equal(ports[0].value, '3');
assert.deepEqual(requests, [
  ['run-tags/run-A', { service: ['mobile,west','checkout'], env: 'blue' }],
  ['tag-values/unifi/ports/port/10/20', { device: ['mobile,west','checkout'] }],
]);
const target = ds.applyTemplateVariables({
  tagFilters: { service: ['$service','checkout','api'], env: '$env' },
  filters: [['device','eq','$service'],['device','ne','$service'],['device','in',['$service','other']]],
}, scopedVars);
assert.deepEqual(JSON.parse(JSON.stringify(target.tagFilters)), { service: ['mobile,west','checkout','api'], env: 'blue' });
assert.deepEqual(JSON.parse(JSON.stringify(target.filters)), [
  ['device','in',['mobile,west','checkout']],['device','not_in',['mobile,west','checkout']],
  ['device','in',['mobile,west','checkout','other']],
]);
await assert.rejects(ds.metricFindQuery('run_tag_values(run-A, device, env=$env, env=blue)', opts), /distinct/);
await assert.rejects(ds.metricFindQuery('run_tag_values(run-A, device, bad)', opts), /distinct/);
await assert.rejects(ds.metricFindQuery('run_tag_values(../demo, device)', opts), /Use tag_keys/);
assert.throws(() => ds.applyTemplateVariables({ tagFilters: { env: [] } }), /at least one/);
