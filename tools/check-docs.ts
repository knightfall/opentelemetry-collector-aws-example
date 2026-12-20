import { existsSync, globSync, readFileSync } from 'node:fs';
import { dirname, join, relative } from 'node:path';
import GithubSlugger from 'github-slugger';

export function readDocuments(): Map<string, string> {
  return new Map(
    globSync(['*.md', 'docs/**/*.md', 'tests/**/*.md']).map((path) => [
      path,
      readFileSync(path, 'utf8'),
    ]),
  );
}

function requireThat(condition: unknown, message: string): asserts condition {
  if (!condition) throw new Error(message);
}

function identifiers(body: string, kind: string) {
  return [
    ...body.replace(/\]\([^)]+\)/g, ']').matchAll(new RegExp('\\b' + kind + '[0-9]{2}\\b', 'g')),
  ]
    .map((match) => match[0])
    .sort();
}

function line(body: string, key: string) {
  const result = body.split('\n').find((l) => l.includes(key));
  requireThat(result, 'Missing field ' + key);
  return result;
}

function equal(actual: string[], expected: string[], source: string) {
  requireThat(
    actual.join(',') === expected.join(','),
    source + ' expected ' + expected.join(',') + ' found ' + actual.join(','),
  );
}

function sections(texts: string[], kind: string, count: number) {
  const found = new Map<string, string>();
  for (const text of texts) {
    for (const section of text.split(/^#{2,} /m)) {
      const id = new RegExp('^(' + kind + '[0-9]{2})(?:\\s|$)').exec(section)?.[1];
      if (!id) continue;
      requireThat(!found.has(id), 'duplicate ' + id);
      found.set(id, section);
    }
  }
  equal(
    [...found.keys()].sort(),
    Array.from({ length: count }, (_, i) => kind + String(i + 1).padStart(2, '0')),
    kind + ' identifiers',
  );
  return found;
}

function checkLinks(documents: Map<string, string>) {
  const headings = new Map<string, Set<string>>();
  for (const [file, contents] of documents) {
    const slugger = new GithubSlugger();
    const anchors = new Set<string>();
    for (const [, heading] of contents.matchAll(/^#{1,6} +(.+)$/gm)) {
      if (heading) anchors.add(slugger.slug(heading.replace(/[*`]/g, '')));
    }
    headings.set(file, anchors);
  }
  for (const [file, contents] of documents) {
    for (const match of contents.matchAll(/\]\(([^)\s]+)\)/g)) {
      const href = match[1];
      if (!href || /^https?:\/\//.test(href)) continue;
      const [name, anchor] = decodeURIComponent(href).split('#');
      const path = name ? join(dirname(file), name) : file;
      requireThat(
        !relative('.', path).startsWith('..') &&
          !path.startsWith('/') &&
          (path.endsWith('.md') ? documents.has(path) : existsSync(path)) &&
          (!anchor || headings.get(path)?.has(anchor)),
        'broken link in ' + file + ' to ' + href,
      );
    }
  }
}

function localChecks() {
  const { scripts } = JSON.parse(readFileSync('package.json', 'utf8')) as {
    scripts: Record<string, string>;
  };
  const suites = new Map<string, string[]>();
  return (id: string, guide: string) => {
    const command = /^Local check — `([^`]+)`$/m.exec(guide)?.[1];
    requireThat(command, id + ' missing local check');
    for (const part of command.split(' && ')) {
      if (part === 'npm ci --ignore-scripts --no-audit --no-fund') continue;
      const match = /^npm run ([a-zA-Z0-9:-]+)(?: -- ([\w-]+(?: [\w-]+)*))?$/.exec(part);
      const script = match?.[1];
      requireThat(script && Object.hasOwn(scripts, script), id + ' invalid local script ' + part);
      const filters = match[2];
      if (!filters) continue;
      const folder = /^vitest run --dir (tests\/[a-z-]+)\b/.exec(scripts[script] ?? '')?.[1];
      requireThat(folder, id + ' no filtered suite ' + part);
      const files = suites.get(folder) ?? globSync(folder + '/**/*.test.ts');
      suites.set(folder, files);
      for (const filter of filters.split(' '))
        requireThat(
          files.some((path) => path.slice(folder.length + 1).includes(filter)),
          id + ' no matching test for ' + filter + ' in ' + folder,
        );
    }
  };
}

export function audit(documents: Map<string, string>) {
  const validateCommand = localChecks();
  function doc(path: string) {
    const value = documents.get('docs/' + path + '.md');
    requireThat(value, 'missing ' + path);
    return value;
  }
  const index = doc('tasks/README');
  const tasks = sections(
    ['foundation', 'infrastructure', 'data-plane', 'operations', 'durable', 'verification'].map(
      (name) => doc('tasks/' + name),
    ),
    'T',
    48,
  );
  const requirements = sections([doc('requirements/traceability')], 'R', 21);
  const scenarios = sections([doc('testing/scenarios')], 'V', 23);
  const decisions = sections([doc('decisions/README')], 'ADR-', 12);
  checkLinks(documents);
  // A link can resolve and still direct an operator to a different task.
  const evidence = doc('implementation/status');
  const linked = new Set<string>();
  for (const [, task, target] of evidence.matchAll(/\[(T\d\d)\]\(\.\.\/tasks\/(T\d\d)\.md\)/g)) {
    requireThat(task && task === target && tasks.has(task), 'Invalid evidence link for ' + task);
    linked.add(task);
  }
  for (const id of tasks.keys()) requireThat(linked.has(id), 'Missing evidence link for ' + id);
  const lock = JSON.parse(readFileSync('package-lock.json', 'utf8')) as {
    packages: Record<string, { version?: string }>;
  };
  const version = lock.packages['node_modules/@aws/durable-execution-sdk-js']?.version;
  const documented = /durable execution SDK ([\d.]+)\b/.exec(doc('automation/workflows'))?.[1];
  requireThat(version && documented === version, 'Reconcile the documented durable execution SDK');
  for (const [id, decision] of decisions) {
    if (/^\*\*Superseded/i.test(decision.split('\n')[2] ?? '')) {
      requireThat(
        identifiers(decision, 'ADR-').some((other) => decisions.has(other) && other !== id),
        id + ' superseded without replacement',
      );
    }
  }
  const wave = new Map<string, number>();
  for (const row of index.matchAll(/^\| (\d+) \| (.*) \|$/gm)) {
    for (const key of identifiers(row[2] ?? '', 'T')) {
      requireThat(tasks.has(key) && !wave.has(key), 'unknown or duplicate dependency wave ' + key);
      wave.set(key, Number(row[1]));
    }
  }
  const issues = new Map<string, number>();
  const dependencies = new Map<string, string[]>();
  const rows = new Map<string, string>();
  for (const row of index.matchAll(
    /^\| \[(T\d\d)\]\(T\d\d.md\) \| (.*?) \| (.*?) \| (.*?) \|$/gm,
  )) {
    const id = row[1] ?? '';
    const issue =
      /^\[#(\d+)\]\(https:\/\/github\.com\/knightfall\/opentelemetry-collector-aws-example\/issues\/\1\)$/.exec(
        row[4] ?? '',
      );
    requireThat(
      issue && !issues.has(id) && !Array.from(issues.values()).includes(Number(issue[1])),
      'Invalid issue link ' + id,
    );
    issues.set(id, Number(issue[1]));
    rows.set(id, row[3] ?? '');
    dependencies.set(id, identifiers(row[3] ?? '', 'T'));
    requireThat(doc('tasks/' + id).startsWith('# ' + id + ' · ' + row[2] + '\n'), id + ' title');
  }
  requireThat(issues.size === tasks.size && wave.size === tasks.size, 'Missing issue or wave');
  for (const [id, body] of tasks) {
    const guide = doc('tasks/' + id);
    validateCommand(id, guide);
    const files = /^- \*\*Files\*\* — (.+)$/m.exec(guide)?.[1];
    requireThat(files, id + ' missing implementation files');
    for (const reference of files.split(', ')) {
      const label = /^\[`([^`]+)`\]/.exec(reference)?.[1];
      requireThat(
        label && reference === '[`' + label + '`](../../' + label + ')',
        id + ' mismatched file reference ' + reference,
      );
    }
    const needs = dependencies.get(id) ?? [];
    for (const dep of needs) {
      requireThat(
        (wave.get(dep) ?? Infinity) < (wave.get(id) ?? 0),
        id + ' dependency cycle or invalid wave ' + dep,
      );
      const number = issues.get(dep);
      requireThat(
        number &&
          rows
            .get(id)
            ?.includes(
              dep +
                ' [#' +
                number +
                '](https://github.com/knightfall/opentelemetry-collector-aws-example/issues/' +
                number +
                ')',
            ),
        id + ' prerequisite issue ' + dep,
      );
    }
    equal(identifiers(line(body, '**Prerequisites**'), 'T'), needs, id + ' checklist');
    equal(
      identifiers(line(guide, '**Needs**'), 'T').filter((t) => t !== id),
      needs,
      id + ' guide',
    );
    const rs = identifiers(line(body, '**Requirements**'), 'R');
    const vs = identifiers(line(body, '**Verification**'), 'V');
    const acceptance = line(guide, 'Acceptance cases');
    equal(identifiers(acceptance, 'R'), rs, id + ' requirements');
    equal(identifiers(acceptance, 'V'), vs, id + ' scenarios');
    requireThat(
      rs.length &&
        vs.length &&
        vs.every((v) => scenarios.has(v)) &&
        rs.every((r) => requirements.has(r)),
      id + ' missing coverage',
    );
    for (const [r, requirement] of requirements) {
      requireThat(
        identifiers(line(requirement, '**Tasks**'), 'T').includes(id) === rs.includes(r),
        id + ' reverse link ' + r,
      );
    }
  }
  for (const [id, body] of requirements) {
    const cases = new Set<string>();
    for (const task of identifiers(line(body, '**Tasks**'), 'T')) {
      for (const v of identifiers(line(tasks.get(task) ?? '', '**Verification**'), 'V'))
        cases.add(v);
    }
    equal(identifiers(line(body, '**Evidence plan**'), 'V'), [...cases].sort(), id + ' evidence');
  }
  return {
    tasks: tasks.size,
    requirements: requirements.size,
    decisions: decisions.size,
    scenarios: scenarios.size,
    issues: issues.size,
  };
}

if (import.meta.main) console.log(audit(readDocuments()));
