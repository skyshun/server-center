import path from 'node:path';
import { resolveGolangciLint } from './scripts/lint-go.mjs';

export default {
  'web/**/*.{ts,tsx,js,mjs,vue}': (filenames) => {
    const webDir = path.resolve('web');
    const relFiles = filenames.map((f) => path.relative(webDir, f).replaceAll('\\', '/'));
    const quotedWeb = relFiles.map((f) => `"${f}"`).join(' ');
    const quotedRoot = filenames.map((f) => `"${f}"`).join(' ');
    return [`pnpm --dir web exec eslint --fix ${quotedWeb}`, `prettier --write ${quotedRoot}`];
  },
  '**/*.{json,css,scss,html,md,yaml,yml}': (filenames) => {
    const quoted = filenames.map((f) => `"${f}"`).join(' ');
    return [`prettier --write ${quoted}`];
  },
  '**/*.go': (filenames) => {
    const goFiles = filenames.filter((f) => !f.replaceAll('\\', '/').includes('proto/gen/'));
    if (goFiles.length === 0) return [];
    const quotedFiles = goFiles.map((f) => `"${f}"`).join(' ');
    const pkgDirs = [
      ...new Set(
        goFiles.map((f) => {
          const relDir = path.relative(process.cwd(), path.dirname(f)).replaceAll('\\', '/');
          return relDir ? `./${relDir}` : '.';
        })
      ),
    ];
    const quotedPkgs = pkgDirs.map((d) => `"${d}"`).join(' ');
    const golangciBin = `"${resolveGolangciLint()}"`;
    return [
      `gofmt -s -w ${quotedFiles}`,
      `${golangciBin} run --allow-parallel-runners ${quotedPkgs}`,
    ];
  },
};
