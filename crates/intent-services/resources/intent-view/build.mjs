import { readFileSync, writeFileSync, renameSync } from 'node:fs';
import { strToU8, zipSync } from 'fflate';

const read = path => readFileSync(path, 'utf8');
const manifest = JSON.parse(read('intent-view.json'));
const files = { 'intent-view.json': strToU8(JSON.stringify(manifest)) };

if (manifest.desktopShell === 'custom') {
  if (manifest.shellApi !== 1 || manifest.permissions.length) throw new Error('Expected shell API 1 and empty permissions');
  const { compile } = await import('svelte/compiler');
  const { default: ts } = await import('typescript');
  const components = ['BenchShell', 'BenchAgentNavigation', 'FrameBenchSidebar'];
  const factories = components.map(name => {
    const filename = name + '.svelte';
    const { js, warnings } = compile(read(filename), { filename, generate: 'client', css: 'injected' });
    for (const warning of warnings) console.warn(filename, warning.message);
    const { outputText } = ts.transpileModule(js.code, {
      compilerOptions: { module: ts.ModuleKind.CommonJS, target: ts.ScriptTarget.ES2022 },
    });
    return `function ${name}() {
      const exports = {};
      ${outputText}
      return exports.default;
    }`;
  });
  const factory = `(sdk) => {
    function require(key) {
      if (!Object.hasOwn(sdk, key)) throw new Error('Unsupported host module ' + key);
      return sdk[key];
    }
    ${factories.join('\n')}
    return sdk.frameOnly ? { FrameBenchSidebar: FrameBenchSidebar() }
      : { BenchShell: BenchShell(), BenchAgentNavigation: BenchAgentNavigation() };
  }`;
  files['shell.js'] = strToU8(factory);
  files['shell.css'] = strToU8(read('shell.css'));
} else {
  files['view.js'] = strToU8(read('view.js'));
  files['view.css'] = strToU8(read('view.css'));
}
writeFileSync('intent-view.zip.tmp', zipSync(files));
renameSync('intent-view.zip.tmp', 'intent-view.zip');
