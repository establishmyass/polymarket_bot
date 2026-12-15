const subs = {};
export const state = {};

/** Run fn now (if the slice has arrived) and every time the server replaces it. */
export function on(slice, fn) {
  (subs[slice] ??= []).push(fn);
  if (slice in state) fn(state[slice]);
}

/** The server always sends whole slices, so applying one twice or out of order is harmless. */
export function apply(slices) {
  Object.assign(state, slices);
  for (const name in slices) subs[name]?.forEach((fn) => fn(slices[name]));
}
