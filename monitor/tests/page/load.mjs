// Lets node import the uncompiled page: its three import names resolve to the stub SDK and to this
// folder's React. Used as `node --import ./load.mjs`.
import { registerHooks } from 'node:module'

const here = import.meta.url
const names = {
  '@hermes/plugin-sdk': new URL('./sdk.mjs', here).href,
  react: import.meta.resolve('react'),
  'react/jsx-runtime': import.meta.resolve('react/jsx-runtime')
}
registerHooks({
  resolve: (specifier, context, next) => (names[specifier] && context.parentURL !== here ? { url: names[specifier], shortCircuit: true } : next(specifier, context))
})
