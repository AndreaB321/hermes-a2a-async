/* Tests of the A2A page, desktop/plugin.js: loaded as the app loads it, uncompiled, with a real React in
 * jsdom, a stand-in SDK (sdk.mjs) and a fake data service.
 *
 * Run: cd monitor/tests/page && npm ci --ignore-scripts && npm test */
import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import { afterEach, beforeEach, test } from 'node:test'
import { JSDOM } from 'jsdom'

const dom = new JSDOM('<!doctype html><body></body>', { url: 'http://localhost/', pretendToBeVisual: true })
const { window } = dom
for (const name of ['window', 'document', 'HTMLElement', 'Element', 'Node', 'Event', 'MouseEvent', 'KeyboardEvent']) globalThis[name] = name === 'window' ? window : window[name]
globalThis.IS_REACT_ACT_ENVIRONMENT = true

let pageWidth = 1300 // of the page and, less its padding, of the map
const observers = new Set()
globalThis.ResizeObserver = class {
  constructor(run) { this.run = run }
  observe() { observers.add(this) }
  disconnect() { observers.delete(this) }
}
window.Element.prototype.getBoundingClientRect = function () {
  const w = this.dataset?.a2a === 'page' ? pageWidth : 560
  return { x: 0, y: 0, left: 0, top: 0, width: w, height: 320, right: w, bottom: 320 }
}
const captured = []
window.Element.prototype.setPointerCapture = function (id) { captured.push([this.dataset.agent, id]) }

const { act, createElement: h } = await import('react')
const { createRoot } = await import('react-dom/client')
const { QueryClient, QueryClientProvider } = await import('@tanstack/react-query')
const sdk = await import('./sdk.mjs')
const source = new URL('../../a2a-monitor/desktop/plugin.js', import.meta.url)
const page = await import(source)

// ── the fake data service ────────────────────────────────────────────────────
const NOW = Date.now() / 1000
let n = 0
function row(over) {
  n += 1
  return {
    key: 'k' + n, start: '', start_ts: NOW - 1000 + n, caller: 'lead', peer: 'homelab', mode: 'async', state: 'completed', duration_s: 12,
    request: 'request ' + n, error: null, task_id: 't' + n, rpc_id: 'r' + n, context_id: 'ctx-' + n, message_id: 'm' + n, resumed: false,
    notes: [], link: [], sources: [], problem: false, question: null, progress: null, session: 'chat-' + n, session_profile: 'lead', turn: null, turn_limit: null,
    ...over
  }
}
function payload(rows, over) {
  const agents = Array.from(new Set(rows.flatMap(r => [r.caller, r.peer]))).sort()
  const edges = new Map()
  rows.forEach(r => {
    const id = r.caller + '>' + r.peer
    const e = edges.get(id) || { caller: r.caller, peer: r.peer, total: 0, open: 0, problems: 0, unknown: 0, last_state: r.state, last_problem: r.problem, last_start_ts: r.start_ts }
    e.total += 1
    e.open += r.state === 'open'
    e.problems += r.problem
    edges.set(id, e)
  })
  const count = test => rows.filter(test).length
  return {
    ok: true, version: 'v' + ++n, generated_at: '', generated_ts: NOW, root: '/r', rows, agents, edges: Array.from(edges.values()), refused_files: 0,
    agent_stats: agents.map(name => ({ name, made: count(r => r.caller === name), received: count(r => r.peer === name), problems: count(r => r.peer === name && r.problem), questions: 0, open: 0, median_duration_s: 12 })),
    summary: { matching: rows.length, problems: count(r => r.problem), questions: count(r => r.question === 'open'), unknown: 0, open: rows.filter(r => r.state === 'open'), median_duration_s: 12 },
    ...over
  }
}

let mounted = []
function makeCtx(answers, storage = new Map()) {
  const asked = []
  return {
    asked, storage_: storage, timers: [],
    rest: async path => {
      asked.push(path)
      const route = path.slice(1).split('?')[0]
      const answer = typeof answers[route] === 'function' ? answers[route](new URLSearchParams(path.split('?')[1])) : answers[route]
      if (answer instanceof Error) throw answer
      return structuredClone(answer)
    },
    storage: { get: (key, initial) => (storage.has(key) ? structuredClone(storage.get(key)) : initial), set: (key, value) => void storage.set(key, structuredClone(value)), remove: key => void storage.delete(key) },
    disposers: [],
    onDispose(run) { this.disposers.push(run) },
    setInterval(run, ms) { this.timers.push([run, ms]) },
    setTimeout(run, ms) { this.timers.push([run, ms]) }
  }
}
const settle = () => act(async () => { for (let i = 0; i < 6; i++) await new Promise(r => setTimeout(r, 0)) })
async function open(answers, storage) {
  const ctx = makeCtx(answers, storage)
  const el = document.body.appendChild(document.createElement('div'))
  const root = createRoot(el)
  const client = new QueryClient()
  await act(async () => root.render(h(QueryClientProvider, { client }, h(page.A2AMonitorPage, { ctx }))))
  await settle()
  const view = {
    el, ctx,
    $: css => el.querySelector(css),
    $$: css => Array.from(el.querySelectorAll(css)),
    poll: async () => { await act(async () => client.refetchQueries({ queryKey: ['a2a-monitor', 'tasks'], type: 'active' })); await settle() },
    close: async () => { await act(async () => root.unmount()); client.clear(); el.remove() }
  }
  mounted.push(view)
  return view
}
const click = async el => { await act(async () => el.dispatchEvent(new window.MouseEvent('click', { bubbles: true, cancelable: true }))); await settle() }
const key = (el, name) => act(async () => el.dispatchEvent(new window.KeyboardEvent('keydown', { key: name, bubbles: true, cancelable: true })))
function pointer(el, type, x, y, over) {
  const ev = new window.MouseEvent(type, { bubbles: true, cancelable: true, clientX: x, clientY: y, button: 0, ...over })
  Object.defineProperties(ev, { pointerId: { value: over?.pointerId ?? 1 }, isPrimary: { value: over?.isPrimary ?? true } })
  return act(async () => el.dispatchEvent(ev))
}
async function type(el, value) {
  await act(async () => {
    Object.getOwnPropertyDescriptor(window.HTMLInputElement.prototype, 'value').set.call(el, value)
    el.dispatchEvent(new window.Event('input', { bubbles: true }))
  })
}
const at = (view, agent) => view.$(`[data-agent="${agent}"]`).getAttribute('transform').match(/-?[\d.]+/g).map(Number)
// Never hand an element to an assertion: when it fails, node prints the element with everything React hangs
// on it, which grows about tenfold every two levels and once took 18 GB. Compare to a boolean first.
const button = (view, text) => view.$$('button').find(b => b.textContent === text)

beforeEach(() => { pageWidth = 1300; sdk.calls.length = 0; captured.length = 0 })
afterEach(async () => { for (const view of mounted) await view.close(); mounted = [] })

// ── what is shown for a state, a request and a reply ─────────────────────────
test('a question is no error, a delivered answer is a success and an unknown state is neutral', () => {
  assert.deepEqual(['open', 'answered'].map(q => [page.stateLabel('input-required', q), page.stateVariant('input-required', q)]), [['question', 'warn'], ['question, answered', 'outline']])
  assert.deepEqual(['delivered', 'completed', 'replied'].map(s => page.stateVariant(s)), ['success', 'success', 'success'])
  assert.deepEqual(['failed', 'undelivered', 'rejected', 'no-reply'].map(s => page.stateVariant(s)), Array(4).fill('destructive'))
  assert.deepEqual([page.stateVariant('resuming'), page.stateLabel('sent'), page.stateVariant('sent')], ['outline', 'unknown outcome', 'outline'])
})

test('the standing opening of a request becomes tags', () => {
  const s = text => Object.values(page.summarizeRequest(text))
  assert.deepEqual(s('Consent: Sam — Sam asked today: update it'), ['Sam', false, 'Sam asked today: update it'])
  assert.deepEqual(s('Consent: Sam Target: the lights'), ['Sam', false, 'Target: the lights'])
  assert.deepEqual(s('READ-ONLY, change nothing. List the disks'), [null, true, 'List the disks'])
  assert.deepEqual(s('Goal: find the leak'), [null, false, 'Find the leak'])
  assert.deepEqual(s('RELAY v1 FROM: a TO: b TEXT: Consent: Sam Goal: fix it'), ['Sam', false, 'Fix it'])
  assert.deepEqual(s('Consent: Sam'), [null, false, 'Consent: Sam']) // nothing else to show
  assert.deepEqual(s('Goals for the week'), [null, false, 'Goals for the week'])
  assert.deepEqual(s('Readonly mounts are slow'), [null, false, 'Readonly mounts are slow'])
  assert.deepEqual(s('Read-only. How much space?'), [null, true, 'How much space?'])
  assert.deepEqual(s('Read-only change nothing: list it'), [null, true, 'List it'])
  assert.deepEqual(s('Consent: none given yet, ask first'), [null, false, 'Consent: none given yet, ask first'])
  for (const text of ['Consent: None yet', 'Consent: NOT given yet', 'Consent: Awaiting Sam']) assert.deepEqual(s(text), [null, false, text])
  assert.equal(s('Read-only, change nothing except the log level')[2], 'Change nothing except the log level')
  assert.deepEqual(s(null), [null, false, ''])
})

test('a reply is split into headings, lists, code, tables and paragraphs', () => {
  const blocks = page.parseBlocks('# Disks ##\nAll **fine**.\nReally.\n\n- sda\n  more\n  - part\n\n- sdb\n\nAfter\n1. one\n```sh\ndf -h\n\n# no title\n```\n| a | b |\n|---|---|\nend')
  assert.deepEqual(blocks.map(b => [b.type, b.type === 'list' ? b.items.map(i => i.mark + ' ' + i.depth + ' ' + i.text) : b.text]), [
    ['h', 'Disks'], ['p', 'All **fine**.\nReally.'], ['list', ['• 0 sda more', '• 1 part', '• 0 sdb']], ['p', 'After'], ['list', ['1. 0 one']],
    ['code', 'df -h\n\n# no title'], ['code', '| a | b |\n|---|---|'], ['p', 'end']
  ])
  assert.deepEqual(page.parseBlocks('```\nnever closed'), [{ type: 'code', text: 'never closed' }])
  assert.deepEqual(page.parseBlocks(''), [])
})

test('calls of one conversation are one group: same caller, peer and context', () => {
  const [a, b, c, d, e] = [row({ context_id: 'x' }), row({ context_id: 'x', turn: 2, turn_limit: 15 }), row({ context_id: 'x', caller: 'other' }), row({ context_id: null }), row({ context_id: null, state: 'open' })]
  const groups = page.groupRows([a, b, c, d, e])
  assert.deepEqual(groups.map(g => g.rows.map(r => r.key)), [[e.key], [d.key], [c.key], [b.key, a.key]])
  assert.deepEqual([groups[3].latest.key, groups[3].first.key, groups[3].turn.turn], [b.key, a.key, 2])
})

// ── the list and the detail ──────────────────────────────────────────────────
test('a conversation unfolds into its calls, and a call opens its detail', async () => {
  const rows = [row({ context_id: 'x', request: 'Consent: Sam — first ask', turn: 1, turn_limit: 15 }), row({ context_id: 'x', request: 'second ask', turn: 6, turn_limit: 15, state: 'failed', problem: true, error: 'broke' })]
  const view = await open({ tasks: payload(rows), task: { ok: true, row: rows[1], events: [] } })
  assert.equal(view.$$('tbody tr[data-state]').length, 1)
  const line = view.$('tr[data-group]')
  assert.match(line.textContent, /lead → homelab.*consent Sam.*First ask.*2 calls · turn 6 of 15 · 1 problem.*broke/) // the latest call's error
  assert.equal(line.querySelector('button').getAttribute('aria-expanded'), 'false')
  await click(line.querySelector('button'))
  assert.deepEqual(view.$$('tr[data-key]').map(tr => tr.dataset.key), [rows[1].key, rows[0].key])
  await click(view.$(`tr[data-key="${rows[1].key}"]`))
  assert.match(view.$('[data-a2a="detail"]').textContent, /lead → homelab.*failed.*turn 6 of 15.*Problem.*broke/)
  await click(line.querySelector('button'))
  assert.equal(view.$$('tr[data-key]').length, 0)
  await click(button(view, 'One by one'))
  assert.equal(view.$$('tr[data-key]').length, 2)
  assert.equal(view.ctx.storage_.get('view'), 'calls')
})

test('a question waits in amber and is not counted as a problem', async () => {
  const rows = [row({ state: 'input-required', question: 'open', error: 'Which disk?' })]
  const view = await open({ tasks: payload(rows), task: { ok: true, row: rows[0], events: [{ ts: NOW, event: 'reply', side: 'peer', profile: 'homelab', state: 'input-required', text: 'Which disk?' }] } })
  assert.match(view.$('[data-a2a="summary"]').textContent, /Problems0Questions waiting1/)
  assert.equal(view.$('tbody tr[data-key] [data-variant="warn"]').textContent, 'question')
  assert.equal(view.$$('tr [data-variant="destructive"]').length, 0)
  await click(view.$('tr[data-key]'))
  const detail = view.$('[data-a2a="detail"]')
  assert.ok(!detail.querySelector('[data-a2a="problem"]'))
  assert.match(detail.querySelector('[data-a2a="answer"]').textContent, /^QuestionWhich disk\?$/)
})

test('a question is a question also when its events cannot be loaded', async () => {
  const view = await open({ tasks: payload([row({ state: 'input-required', question: 'open', error: 'Which disk?' })]), task: { ok: false, error: 'OSError' } })
  await click(view.$('tr[data-key]'))
  assert.ok(!view.$('[data-a2a="problem"]'))
  assert.match(view.$('[data-a2a="answer"]').textContent, /^QuestionWhich disk\?$/)
})

test('the detail shows the delivered answer formatted and opens the chat of the call', async () => {
  const rows = [row({ session: 'stored-7', session_profile: 'default' })]
  const events = [
    { ts: NOW - 9, event: 'request', side: 'caller', profile: 'lead', state: '', text: 'check\nthe disks' },
    { ts: NOW - 5, event: 'reply', side: 'peer', profile: 'homelab', state: 'completed', text: '# Disks - sda' },
    { ts: NOW - 4, event: 'delivered', side: 'caller', profile: 'lead', state: 'delivered', text: '# Disks\n- `sda` is **fine**\n- <img src=x onerror=alert(1)> [a](http://x.test)' }
  ]
  const view = await open({ tasks: payload(rows), task: { ok: true, row: rows[0], events } })
  await click(view.$('tr[data-key]'))
  const answer = view.$('[data-a2a="answer-text"]')
  assert.deepEqual([answer.querySelectorAll('li').length, answer.querySelector('code').textContent, answer.querySelector('strong').textContent], [2, 'sda', 'fine'])
  assert.equal(view.el.querySelectorAll('img, a, script').length, 0)
  assert.match(answer.textContent, /<img src=x onerror=alert\(1\)> \[a\]\(http:\/\/x\.test\)/)
  assert.equal(view.$('[data-a2a="events"]').lastChild.querySelector('[data-variant]').dataset.variant, 'success')
  await click(button(view, 'Open chat'))
  assert.deepEqual(sdk.calls, [['openSession', 'stored-7', { profile: 'default' }]])
})

test('a call without a known chat has no button for it', async () => {
  const rows = [row({ session: null })]
  const view = await open({ tasks: payload(rows), task: { ok: false, error: 'NotFound' } })
  await click(view.$('tr[data-key]'))
  assert.ok(!button(view, 'Open chat'))
  assert.match(view.$('[data-a2a="detail"]').textContent, /no longer on record/)
})

test('an open call shows what the agent is doing', async () => {
  const rows = [row({ state: 'open', duration_s: null, progress: 'reading the logs' })]
  const view = await open({ tasks: payload(rows), task: { ok: true, row: rows[0], events: [] } })
  assert.equal(view.$('tr [data-a2a="progress"]').textContent, 'reading the logs')
  await click(view.$('tr[data-key]'))
  assert.match(view.$('[data-a2a="latest"]').textContent, /reading the logs/)
})

test('the search looks at the agents, the request and the state, for every word', async () => {
  const view = await open({ tasks: payload([row({ request: 'update the disks' }), row({ request: 'update the lights', peer: 'finance' })]) })
  const found = async text => { await type(view.$('input[aria-label="Search the calls"]'), text); return view.$$('tr[data-key]').length }
  assert.deepEqual([await found('UPDATE'), await found('update finance'), await found('disks finance'), await found('completed')], [2, 1, 0, 2])
  await found('nothing like it')
  assert.match(view.$('[data-empty]').textContent, /No call matches/)
})

// ── the width of the page ────────────────────────────────────────────────────
test('the detail is beside the list on a wide page and over it on a narrower one', async () => {
  const answers = { tasks: payload([row()]), task: { ok: false, error: 'NotFound' } }
  for (const [width, layout, position, list] of [[1300, 'wide', '', 'table'], [800, 'medium', 'absolute', 'table'], [400, 'phone', 'absolute', 'cards']]) {
    pageWidth = width
    const view = await open(answers)
    assert.equal(view.$('[data-a2a="page"]').dataset.layout, layout)
    assert.ok(view.$(`[data-a2a="${list}"]`), layout)
    const opener = view.$('[data-key] button')
    opener.focus()
    await click(opener)
    const detail = view.$('[data-a2a="detail"]')
    assert.equal(detail.style.position, position)
    if (layout === 'phone') assert.equal(detail.style.width, '100%')
    if (position) assert.equal(document.activeElement.textContent, 'Close')
    await key(window.document.body, 'Escape')
    assert.ok(!view.$('[data-a2a="detail"]'), layout + ': Escape closes the detail')
    if (position) assert.ok(document.activeElement === opener, layout + ': the focus is back')
    await view.close()
    mounted = []
  }
})

test('a card on a phone holds the whole call', async () => {
  pageWidth = 400
  const view = await open({ tasks: payload([row({ request: 'check the disks', state: 'failed', problem: true, error: 'no route' })]) })
  assert.match(view.$('[data-a2a="cards"] li').textContent, /lead → homelab.*12\.0s.*failed.*check the disks.*no route/)
  assert.ok(!view.$('[data-a2a="table"]'))
})

// ── the agent map ────────────────────────────────────────────────────────────
const star = () => payload(['homelab', 'finance', 'kitchen', 'mailroom'].map(peer => row({ peer })))

test('the busiest agent starts in the middle and every place is inside the map', () => {
  const data = star()
  const pos = page.placeAgents(data.agents, data.edges, {})
  assert.deepEqual(pos.lead, { x: 0.5, y: 0.5 })
  assert.ok(Object.values(pos).every(p => p.x >= 0 && p.x <= 1 && p.y >= 0 && p.y <= 1))
  assert.equal(new Set(Object.values(pos).map(p => p.x.toFixed(3) + p.y.toFixed(3))).size, 5)
  const later = page.placeAgents([...data.agents, 'new'], data.edges, pos)
  data.agents.forEach(name => assert.deepEqual(later[name], pos[name]))
  assert.ok(Object.keys(pos).every(name => Math.hypot(pos[name].x - later.new.x, pos[name].y - later.new.y) > 0.15))
  assert.deepEqual(page.placeAgents(['a'], [], { a: { x: 'bad', y: 4 } }).a, { x: 0.5, y: 0.5 })
  assert.deepEqual(page.placeAgents([], [], {}), {})
  assert.deepEqual(page.toFraction({ x: -900, y: 9000 }, { w: 560, h: 320 }), { x: 0, y: 1 })
})

test('an agent is dragged, stays there across polls and visits, and the drag does not filter', async () => {
  const storage = new Map()
  let data = star()
  const view = await open({ tasks: () => data }, storage)
  const before = Object.fromEntries(data.agents.map(a => [a, at(view, a)]))
  const node = view.$('[data-agent="finance"]')
  await pointer(node, 'pointerdown', 100, 100)
  await pointer(node, 'pointermove', 140, 130)
  assert.ok(node.hasAttribute('data-dragging'))
  assert.equal(storage.has('layout'), false) // not kept before the drop
  await pointer(node, 'pointerup', 140, 130)
  await click(node) // the browser's click that ends the drag
  const there = at(view, 'finance')
  const clampX = Math.min(before.finance[0] + 40, 560 - 46), clampY = Math.min(before.finance[1] + 30, 320 - 40)
  assert.ok(Math.abs(there[0] - clampX) < 0.2 && Math.abs(there[1] - clampY) < 0.2, String(there))
  assert.deepEqual([captured, node.hasAttribute('data-dragging'), node.getAttribute('aria-pressed')], [[['finance', 1]], false, 'false'])
  data = payload([...data.rows, row({ caller: 'kitchen', peer: 'mailroom' }), row({ caller: 'kitchen', peer: 'new' }), row({ caller: 'kitchen', peer: 'finance' }), row({ caller: 'kitchen', peer: 'homelab' })])
  await view.poll()
  assert.deepEqual(at(view, 'finance'), there)
  for (const a of ['lead', 'homelab', 'kitchen', 'mailroom']) assert.deepEqual(at(view, a), before[a], a + ' moved by new traffic')
  assert.ok(view.$('[data-agent="new"]'))
  const again = await open({ tasks: data }, storage)
  assert.deepEqual(at(again, 'finance'), there)
  await click(button(again, 'Reset layout'))
  assert.notDeepEqual(at(again, 'finance'), there)
  assert.deepEqual([storage.get('layout'), !!button(again, 'Reset layout')], [{}, false])
})

test('a press that hardly moves is a click: it filters by the agent, and again shows all', async () => {
  const view = await open({ tasks: star() })
  const node = view.$('[data-agent="finance"]')
  for (const [pressed, rows] of [['true', 1], ['false', 4]]) {
    await pointer(node, 'pointerdown', 100, 100)
    await pointer(node, 'pointermove', 102, 101)
    await pointer(node, 'pointerup', 102, 101)
    await click(node)
    assert.deepEqual([node.getAttribute('aria-pressed'), view.$$('tr[data-key]').length], [pressed, rows])
  }
  assert.equal(view.ctx.storage_.has('layout'), false)
})

test('only the primary button drags, and a cancelled drag goes back', async () => {
  const view = await open({ tasks: star() })
  const node = view.$('[data-agent="finance"]')
  const start = at(view, 'finance')
  await pointer(node, 'pointerdown', 100, 100, { button: 2 })
  await pointer(node, 'pointermove', 30, 30)
  assert.deepEqual(at(view, 'finance'), start)
  await pointer(node, 'pointerdown', 100, 100)
  await pointer(node, 'pointermove', 60, 60)
  await pointer(node, 'pointermove', 0, 0, { pointerId: 2 }) // another finger
  assert.notDeepEqual(at(view, 'finance'), start)
  await pointer(node, 'pointercancel', 60, 60)
  assert.deepEqual([at(view, 'finance'), view.ctx.storage_.has('layout')], [start, false])
})

test('a finger on an agent does not scroll the page, elsewhere on the map it does', async () => {
  const view = await open({ tasks: star() })
  const node = view.$('[data-agent="finance"]')
  const scrolls = el => { const ev = new window.Event('touchmove', { bubbles: true, cancelable: true }); el.dispatchEvent(ev); return !ev.defaultPrevented }
  assert.equal(scrolls(view.$('svg')), true)
  await pointer(node, 'pointerdown', 100, 100)
  assert.equal(scrolls(node), false)
  await pointer(node, 'pointerup', 100, 100)
  assert.equal(scrolls(node), true)
})

test('the arrow keys move an agent up to the edge and say so', async () => {
  const view = await open({ tasks: star() })
  const node = view.$('[data-agent="lead"]')
  const [x, y] = at(view, 'lead')
  await key(node, 'ArrowRight')
  await key(node, 'ArrowUp')
  assert.deepEqual(at(view, 'lead'), [x + 15, y - 15])
  assert.equal(view.$('[aria-live]').textContent, 'lead moved up')
  for (let i = 0; i < 40; i++) await key(node, 'ArrowLeft')
  assert.equal(at(view, 'lead')[0], 46)
  assert.equal(view.$('[aria-live]').textContent, 'lead is at the edge')
  await key(node, 'Enter')
  assert.equal(node.getAttribute('aria-pressed'), 'true')
})

// ── polling ──────────────────────────────────────────────────────────────────
test('the page names the version it has, and an unchanged answer keeps the calls and moves the clock', async () => {
  const data = payload([row(), row()])
  const answers = { tasks: q => (q.get('known') === data.version ? { ok: true, unchanged: true, version: data.version, generated_at: '', generated_ts: NOW + 3600 } : data) }
  const view = await open(answers)
  const clock = view.$('h2').parentNode.textContent
  const lines = view.$$('tr[data-key]')
  await view.poll()
  assert.match(view.ctx.asked.at(-1), new RegExp('&known=' + data.version + '$'))
  assert.doesNotMatch(view.ctx.asked[0], /known/)
  assert.deepEqual(view.$$('tr[data-key]').map((line, i) => line === lines[i]), [true, true])
  assert.notEqual(view.$('h2').parentNode.textContent, clock)
  await click(view.$('[data-option="7d"]'))
  assert.doesNotMatch(view.ctx.asked.at(-1), /known/) // another window: what the page has is of no use
  assert.equal(view.ctx.storage_.get('window'), '7d')
})

test('a failing poll keeps the last data and says it is old; without data the page says what is wrong', async () => {
  const data = payload([row()])
  const answers = { tasks: data }
  const view = await open(answers)
  answers.tasks = new Error('offline')
  await view.poll()
  assert.equal(view.$$('tr[data-key]').length, 1)
  assert.match(view.$('[role="status"]').textContent, /unreachable \(offline\).*Showing the data of/)
  const none = await open({ tasks: { ok: false, error: 'OSError' } })
  assert.match(none.$('[role="alert"]').textContent, /answered with an error \(OSError\)/)
})

test('an unusable stored choice is ignored', async () => {
  const view = await open({ tasks: star() }, new Map([['layout', 'x'], ['view', 7], ['window', '9y']]))
  assert.equal(view.$$('[data-agent]').length, 5)
  assert.match(view.ctx.asked[0], /since=24h/)
})

// ── notifications ────────────────────────────────────────────────────────────
const item = over => ({ key: 'a', kind: 'question', caller: 'lead', peer: 'homelab', text: 'Which disk?', session: 'chat-1', session_profile: 'default', ...over })
async function watch(items, { away = false, storage = new Map() } = {}) {
  const ctx = makeCtx({ attention: items instanceof Error ? items : { ok: true, items } }, storage)
  const native = []
  ctx.os = { notify: input => void native.push(input) }
  document.hasFocus = () => !away
  const check = page.watchAttention(ctx)
  await check()
  return { ctx, native, check }
}

test('in the app a waiting question is announced once, in a message that stays', async () => {
  const storage = new Map()
  await watch([item()], { storage })
  const [, message] = sdk.calls[0]
  assert.deepEqual([sdk.calls.length, message.kind, message.title, message.message], [1, 'warning', 'homelab asked a question', 'Which disk?'])
  message.action.onClick()
  assert.deepEqual(sdk.calls[1], ['openSession', 'chat-1', { profile: 'default' }])
  await watch([item()], { storage })
  assert.equal(sdk.calls.length, 2)
  assert.equal((await watch([item()], { storage, away: true })).native.length, 0)
})

test('while away the system tells once, and what it may have dropped is told again in the app', async () => {
  const { ctx, native, check } = await watch([item({ kind: 'undelivered', delivery: 'chat' })], { away: true })
  await check()
  assert.deepEqual([native.length, native[0].title, native[0].body, native[0].activate, sdk.calls.length], [1, 'A result from homelab was not delivered', 'Open the chat to receive it.', undefined, 0])
  assert.equal(ctx.storage_.has('seen'), false)
  assert.equal((await watch([item({ kind: 'undelivered' })], { away: true, storage: ctx.storage_ })).native.length, 0) // another window
  document.hasFocus = () => true
  await check()
  await check()
  assert.deepEqual([native.length, sdk.calls.map(c => c[0])], [1, ['notify']])
})

test('a system notification that was clicked is not repeated', async () => {
  const { native, check } = await watch([item()], { away: true })
  native[0].onActivate()
  document.hasFocus = () => true
  await check()
  assert.deepEqual(sdk.calls, [['openSession', 'chat-1', { profile: 'default' }]])
})

test('two system notifications clicked one after the other are both settled', async () => {
  const items = [item()]
  const { native, check } = await watch(items, { away: true })
  items.push(item({ key: 'b' }))
  await check()
  native.forEach(input => input.onActivate())
  sdk.calls.length = 0
  document.hasFocus = () => true
  await check()
  assert.deepEqual([native.length, sdk.calls], [2, []])
})

test('several at once are one notification, and one without a chat leads to the page', async () => {
  const { native } = await watch([item(), item({ key: 'b' })], { away: true })
  assert.deepEqual([native.length, native[0].title], [1, '2 A2A calls need you'])
  native[0].onActivate()
  await watch([item({ session: null })])
  sdk.calls[1][1].action.onClick()
  assert.deepEqual([sdk.calls[0], sdk.calls[2]], [['navigate', '/a2a'], ['navigate', '/a2a']])
})

test('what is said about a result not delivered is what will happen to it', async () => {
  await watch([item({ kind: 'undelivered', delivery: 'retry' })])
  assert.equal(sdk.calls[0][1].message, 'The gateway keeps trying to deliver it.')
  const rows = [row({ state: 'undelivered', problem: true, error: 'x', delivery: 'given-up' }), row({ state: 'undelivered', problem: true, error: 'x', delivery: 'chat' })]
  const view = await open({ tasks: payload(rows), task: { ok: false, error: 'NotFound' } })
  for (const [r, said] of [[rows[0], /The gateway gave up delivering it/], [rows[1], /Open the chat to receive it/]]) {
    await click(view.$(`tr[data-key="${r.key}"]`))
    assert.match(view.$('[data-a2a="detail"]').textContent, said)
  }
})

test('a data service that cannot answer is not announced and is asked again', async () => {
  const { ctx } = await watch(new Error('offline'))
  assert.deepEqual([sdk.calls.length, ctx.timers.map(t => t[1])], [0, [60000, 5000]])
  await ctx.timers[0][0]()
  assert.equal(ctx.asked.length, 2)
})

// ── the dot beside the sidebar entry ─────────────────────────────────────────
const dotNow = () => document.documentElement.getAttribute('data-a2a-dot')
async function dot(t, first = []) {
  let answer = payload(first)
  const ctx = makeCtx({ tasks: q => (answer instanceof Error || q.get('known') !== answer.version ? answer : { ok: true, unchanged: true, version: answer.version, generated_ts: answer.generated_ts }) })
  const check = page.watchDot(ctx)
  t.after(() => ctx.disposers.forEach(run => run()))
  await check()
  return { ctx, check, rows: async (rows, over) => { answer = rows instanceof Error ? rows : payload(rows, over); await check() } }
}

test('the dot is red while a call runs, then green or yellow by how it ended', async t => {
  const old = row({ state: 'failed', problem: true })
  const d = await dot(t, [old])
  assert.equal(dotNow(), null) // what ended before the first look is not news
  const call = over => row({ key: 'call', ...over })
  await d.rows([old, call({ state: 'open' })])
  assert.equal(dotNow(), 'running')
  await d.rows([old, call()])
  assert.equal(dotNow(), 'done')
  await d.check() // an unchanged answer keeps it
  assert.match(d.ctx.asked.at(-1), /known=v/)
  assert.equal(dotNow(), 'done')
  await d.rows([old, call({ state: 'undelivered', problem: true }), row({})])
  assert.equal(dotNow(), 'problem') // a later success does not hide a failure
  await d.rows([old, call({ state: 'undelivered', problem: true }), row({ state: 'open' })])
  assert.equal(dotNow(), 'running')
})

test('a blocking call is running while it has no reply yet, and a problem when none came', async t => {
  const d = await dot(t)
  const call = row({ state: 'no-reply', problem: true, mode: 'blocking', duration_s: null, start_ts: NOW - 5 })
  await d.rows([call])
  assert.equal(dotNow(), 'running')
  await d.rows([call], { generated_ts: NOW + 1000 })
  assert.equal(dotNow(), 'problem')
})

test('a question and an unknown outcome are neither green nor yellow', async t => {
  const d = await dot(t)
  await d.rows([row({ state: 'input-required', question: 'open' }), row({ state: 'sent', start_ts: NOW - 5000 })])
  assert.equal(dotNow(), null)
})

test('opening the A2A page settles the dot, and it stays off afterwards', async t => {
  const d = await dot(t)
  const ended = [row({ state: 'failed', problem: true })]
  await d.rows(ended)
  assert.equal(dotNow(), 'problem')
  const view = await open({ tasks: payload(ended) })
  await d.check()
  assert.equal(dotNow(), null)
  await view.close()
  mounted = []
  await d.check()
  assert.equal(dotNow(), null)
  await d.rows([...ended, row({})])
  assert.equal(dotNow(), 'done')
})

test('without an answer there is no dot, and removing the plugin removes it', async t => {
  const d = await dot(t)
  await d.rows([row({ state: 'open' })])
  await d.rows(new Error('offline'))
  assert.equal(dotNow(), null)
  await d.rows([row({ state: 'open' })])
  assert.equal(dotNow(), 'running')
  const styles = document.head.querySelectorAll('style').length
  d.ctx.disposers.forEach(run => run())
  assert.deepEqual([dotNow(), document.head.querySelectorAll('style').length], [null, styles - 1])
})

// ── the package ──────────────────────────────────────────────────────────────
test('the plugin registers its page and its place in the sidebar', () => {
  const ctx = makeCtx({})
  let made
  ctx.registerMany = list => (made = list)
  page.default.register(ctx)
  ctx.disposers.forEach(run => run())
  assert.deepEqual([page.default.id, made.map(c => [c.area, c.data.path])], ['a2a-monitor', [['routes', '/a2a'], ['sidebar-nav', '/a2a']]])
})

test('the page takes its colours from the theme and never writes HTML', () => {
  const text = readFileSync(source, 'utf8')
  assert.deepEqual(text.match(/(?<!url\()#[0-9a-f]{3,8}\b|\b(?:rgba?|hsla?|oklch)\(|dangerouslySetInnerHTML|innerHTML/gi), null)
  assert.deepEqual(Array.from(text.matchAll(/^import .* from '(.+)'$/gm), m => m[1]), ['@hermes/plugin-sdk', 'react'])
})
