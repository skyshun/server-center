import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { execSync, spawnSync } from 'node:child_process';

export function resolveGolangciLint() {
  const exe = process.platform === 'win32' ? 'golangci-lint.exe' : 'golangci-lint';
  try {
    const gopath = execSync('go env GOPATH', { encoding: 'utf8' }).trim();
    if (gopath) {
      const candidate = path.join(gopath, 'bin', exe);
      if (fs.existsSync(candidate)) return candidate;
    }
  } catch {
    // ignore
  }
  const homeCandidate = path.join(os.homedir(), 'go', 'bin', exe);
  if (fs.existsSync(homeCandidate)) return homeCandidate;
  return 'golangci-lint';
}

if (
  import.meta.url === `file://${process.argv[1].replaceAll('\\', '/')}` ||
  process.argv[1]?.endsWith('lint-go.mjs')
) {
  const bin = resolveGolangciLint();
  const args = process.argv.slice(2);
  const finalArgs = args.length > 0 ? args : ['run', './...'];
  const res = spawnSync(bin, finalArgs, { stdio: 'inherit' });
  process.exit(res.status ?? 1);
}
