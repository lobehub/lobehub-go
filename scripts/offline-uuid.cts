// Replaces utils/uuid.ts in record-replies.mts: ids are counted, so both sides agree on them.
export const nanoid = () => {
  // Image ids are made after the event was sent and never leave the callbacks.
  if (new Error('where').stack!.includes('events.ts')) return 'image';
  const state = globalThis as any;
  state.recordedIds = (state.recordedIds ?? 0) + 1;
  return `id${state.recordedIds}`;
};
export const createNanoId = () => nanoid;
