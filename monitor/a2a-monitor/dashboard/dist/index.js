/* The A2A page lives in the Hermes Webapp and Desktop app (desktop/plugin.js). `hermes dashboard` still loads
 * the script of every package that has data routes and reports one that registers nothing, so this registers
 * an empty component; the manifest hides its tab. */
window.__HERMES_PLUGINS__?.register("a2a-monitor", () => null);
