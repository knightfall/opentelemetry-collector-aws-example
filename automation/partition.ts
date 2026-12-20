import { z } from 'zod';

const id = z
  .string()
  .min(1)
  .max(192)
  .regex(/^[A-Za-z0-9._:-]+$/);
export const decimalOffset = z
  .string()
  .regex(/^(?:0|[1-9][0-9]{0,18})$/)
  .refine((s) => s.length < 19 || s <= '9223372036854775807');
const position = z.number().int().nonnegative();
const identity = z.strictObject({
  deploymentId: id,
  clusterArn: z
    .string()
    .max(512)
    .regex(/^arn:[\w-]+:kafka:[\w-]+:\d{12}:cluster\/[\w-]+\/[\w-]+$/),
  topic: id,
  topicId: id,
  group: id,
  partition: position,
  bootId: id,
  startId: id,
  memberId: id,
  routeGeneration: position,
});
const event = identity.extend({ eventId: id, sequence: position.positive() });
const record = identity.extend({
  epoch: position.positive(),
  offset: z.union([position, decimalOffset]),
  attemptId: id,
});
export const dispositionRequest = z.discriminatedUnion('operation', [
  event.extend({ operation: z.literal('assign') }),
  event.extend({ operation: z.literal('revoke') }),
  record.extend({ operation: z.literal('claim') }),
  record.extend({
    operation: z.literal('settle'),
    result: z.enum(['delivered', 'excluded', 'retryable', 'permanent', 'unknown']),
  }),
]);
export type DispositionRequest = z.infer<typeof dispositionRequest>;
export type DispositionResponse = {
  status: 'pending' | 'granted' | 'sealed' | 'send' | 'mark' | 'retry' | 'hold';
  epoch: number;
};
