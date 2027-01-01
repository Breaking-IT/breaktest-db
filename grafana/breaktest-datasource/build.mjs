import { execFileSync } from 'node:child_process';
import { copyFileSync, readFileSync, writeFileSync } from 'node:fs';

// Use the same locked package metadata as the DB release workflow.
const metadata = JSON.parse(
  execFileSync('cargo', ['metadata', '--locked', '--no-deps', '--format-version', '1'], { cwd: '../..' }),
);
const { version } = metadata.packages.find((pkg) => pkg.name === 'breaktest-db');
const plugin = JSON.parse(readFileSync('src/plugin.json', 'utf8'));
plugin.info.version = version;
plugin.info.updated = new Date().toISOString().slice(0, 10);
writeFileSync('dist/plugin.json', JSON.stringify(plugin, null, 2) + '\n');
copyFileSync('src/logo.svg', 'dist/logo.svg');
console.log(plugin.id, version);
