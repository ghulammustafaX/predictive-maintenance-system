import {build} from 'esbuild';
import {fileURLToPath} from 'node:url';

await build({
  absWorkingDir: fileURLToPath(new URL('.', import.meta.url)),
  entryPoints: ['src/reports/main.jsx'],
  bundle: true, minify: true, outfile: 'dist/reports.js'
});
