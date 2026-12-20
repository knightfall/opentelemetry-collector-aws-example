import { readFileSync } from 'node:fs';
import { z } from 'zod';

const summary = z.strictObject({
  findings: z.array(z.unknown()).length(0),
  acknowledged: z.array(z.unknown()),
});

// Publish counts only. The checks themselves retain the exact, scoped
// exception records under cdk.out/reviews for local operator review.
for (const mode of ['ebs', 'msk'])
  for (const phase of ['create', 'import', 'serving']) {
    const name = mode + '-' + phase;
    const result = summary.parse(
      JSON.parse(readFileSync('cdk.out/reviews/' + name + '.json', 'utf8')),
    );
    console.log(
      'CDK Nag %s, %d findings, %d reviewed exceptions',
      name,
      result.findings.length,
      result.acknowledged.length,
    );
  }
