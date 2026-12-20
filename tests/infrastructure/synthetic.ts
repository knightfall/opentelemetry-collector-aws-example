import { fileURLToPath } from 'node:url';
import { exampleEnvironment, exampleInventory } from '../../bin/fixtures.js';

export { exampleInventory };
export function syntheticEnvironment(...args: Parameters<typeof exampleEnvironment>) {
  const props = exampleEnvironment(...args);
  props.functionAssetPath = fileURLToPath(new URL('./assets/', import.meta.url));
  return props;
}
