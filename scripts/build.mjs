import { execFileSync } from 'node:child_process';
import fs from 'node:fs';
import path from 'node:path';

const rootDir = path.resolve(import.meta.dirname, '..');
const distDir = path.join(rootDir, 'dist');
const tscBin = path.join(rootDir, 'node_modules', 'typescript', 'bin', 'tsc');

// 0. Guard against version drift between package.json and src/core/version.ts
const pkg = JSON.parse(fs.readFileSync(path.join(rootDir, 'package.json'), 'utf8'));
const versionSrc = fs.readFileSync(path.join(rootDir, 'src', 'core', 'version.ts'), 'utf8');
const match = versionSrc.match(/export const VERSION = ['"]([^'"]+)['"]/);
if (!match || match[1] !== pkg.version) {
  throw new Error(
    `Version mismatch: package.json has "${pkg.version}" but src/core/version.ts has "${match?.[1] ?? 'none'}"`,
  );
}

// 1. Wipe stale build artifacts
fs.rmSync(distDir, { recursive: true, force: true });

// 2. Compile TypeScript (JS + .d.ts + source maps)
execFileSync(process.execPath, [tscBin, '-p', path.join(rootDir, 'tsconfig.build.json')], {
  cwd: rootDir,
  stdio: 'inherit',
});

// 3. Rewrite relative `.ts` import/export specifiers in emitted `.d.ts` files to `.js`
//    (TypeScript's rewriteRelativeImportExtensions rewrites .js emit, not .d.ts emit.)
const FROM_TS_RE = /(\bfrom\s+['"])(\.\.?\/[^'"]+)\.ts(['"])/g;
const IMPORT_TS_RE = /(\bimport\(\s*['"])(\.\.?\/[^'"]+)\.ts(['"]\s*\))/g;

function walkDts(dir) {
  for (const entry of fs.readdirSync(dir, { withFileTypes: true })) {
    const fullPath = path.join(dir, entry.name);
    if (entry.isDirectory()) {
      walkDts(fullPath);
    } else if (entry.isFile() && entry.name.endsWith('.d.ts')) {
      const original = fs.readFileSync(fullPath, 'utf8');
      let rewritten = original.replace(FROM_TS_RE, '$1$2.js$3').replace(IMPORT_TS_RE, '$1$2.js$3');
      if (
        rewritten.includes('Symbol.asyncDispose') &&
        !rewritten.includes('reference lib="esnext.disposable"')
      ) {
        rewritten = `/// <reference lib="esnext.disposable" />\n${rewritten}`;
      }
      if (rewritten !== original) {
        fs.writeFileSync(fullPath, rewritten, 'utf8');
      }
      if (/['"]\.\.?\/[^'"]+\.ts['"]/.test(rewritten)) {
        throw new Error(`Unrewritten relative .ts specifier left in ${fullPath}`);
      }
    }
  }
}

walkDts(distDir);
