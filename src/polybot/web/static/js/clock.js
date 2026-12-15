import { on } from "./state.js";

/** Server time, so a phone with a wrong clock never shows a false countdown or a false stall. */
let skew = 0;
on("clock", (c) => (skew = c.now - Date.now() / 1000));
export const now = () => Date.now() / 1000 + skew;
