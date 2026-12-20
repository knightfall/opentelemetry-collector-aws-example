import { App } from 'aws-cdk-lib';
import { Template } from 'aws-cdk-lib/assertions';
import { expect, it } from 'vitest';
import { createCollectorStacks } from '../../lib/stacks/index.js';
import { prepared } from './fixture.js';

it.each([['main'], ['main', 'a'], ['main', 'b'], ['main', 'a', 'b']].map((routes) => ({ routes })))(
  'grants and binds only the provisioned MSK routes $routes',
  ({ routes }) => {
    const props = prepared('msk', 'empty', 'import');
    props.routes = props.routes.filter(({ role }) => routes.includes(role));
    const { automation, permissions } = createCollectorStacks(
      new App({ autoSynth: false }),
      'Example',
      props,
    );
    const template = Template.fromStack(automation);
    const expected = Object.fromEntries(
      props.routes.map(({ role, destinationId }) => [role, destinationId]),
    );
    expect(Object.keys(expected).sort()).toEqual(routes.toSorted());
    for (const handler of ['configureInventory', 'initializeOffsets', 'observeKafka']) {
      template.hasResourceProperties('AWS::Lambda::Function', {
        FunctionName: 'otel-example-' + handler,
        Environment: { Variables: { MSK_DESTINATIONS: JSON.stringify(expected) } },
      });
    }
    const policy = JSON.stringify(Template.fromStack(permissions).toJSON());
    const groups = new Set(policy.match(/example\.(?:main|a|b)\.(?:metrics|logs|traces)/g));
    expect(groups).toEqual(
      new Set(
        routes.flatMap((role) =>
          ['metrics', 'logs', 'traces'].map((signal) => 'example.' + role + '.' + signal),
        ),
      ),
    );
  },
);

it('refuses unobservable partition counts even for directly supplied stack properties', () => {
  const props = prepared('msk', 'empty', 'import');
  if (props.buffer.durability !== 'msk') throw new Error('Expected an MSK fixture');
  props.buffer.partitions = 257;
  expect(() => createCollectorStacks(new App({ autoSynth: false }), 'Example', props)).toThrow(
    'CAPACITY_INVALID',
  );
});
