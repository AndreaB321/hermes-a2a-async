/* A2A monitor: the page of the Hermes Webapp and Desktop app. Plain ESM, no build step, loaded
 * uncompiled by the app.
 *
 * The app copies this file into $HERMES_HOME/desktop-plugins/a2a-monitor/; ctx.rest('/tasks') reaches the
 * package's dashboard/plugin_api.py at /api/plugins/a2a-monitor/tasks. The page only calls the read-only
 * GET routes /tasks, /task and /attention. Every text that comes from an audit line or a record
 * (peer-supplied) is rendered as React text children or attributes, never as HTML, and never as a link.
 *
 * React itself comes from `react`, one of the three specifiers the loader resolves (the SDK does not
 * re-export createElement or the hooks). */
// prettier-ignore
import { Badge, Button, Checkbox, EmptyState, ErrorState, ROUTES_AREA, SIDEBAR_NAV_AREA, SearchField, SegmentedControl, Select, SelectContent, SelectItem, SelectTrigger, SelectValue, StatusDot, host, useQuery } from '@hermes/plugin-sdk'
import { Fragment, createElement as h, useCallback, useEffect, useMemo, useRef, useState } from 'react'

const PLUGIN_ID = 'a2a-monitor'
const ROUTE = '/a2a'
const POLL_MS = 2000
const DETAIL_POLL_MS = 5000
const ATTENTION_POLL_MS = 60000
const DOT_POLL_MS = 3000
const DOT_WINDOW = '24h'
// A blocking call has no record of its own while it runs: its lines look like those of a call without a
// reply. Until this many seconds after its start it counts as running.
const BLOCKING_MAX_S = 900
const LIMIT = 200
const ALL = '__all__' // Radix Select refuses an empty-string item value
const LIVE_STATES = new Set(['open', 'working', 'submitted'])
const DONE_STATES = new Set(['completed', 'replied', 'delivered'])
const PROBLEM_STATES = new Set(['failed', 'error', 'rejected', 'refused', 'lost', 'undelivered', 'no-reply', 'canceled', 'auth-required'])
const WINDOWS = [
  ['1h', 'last hour'],
  ['24h', 'last 24 hours'],
  ['7d', 'last 7 days']
]
// Of the page area, not of the window: the app's sidebar and chat take their share.
const PHONE_BELOW = 640
const SIDE_BY_SIDE_FROM = 1000

// Theme tokens only, so the page reskins with every theme.
const T = {
  text: 'var(--ui-text-primary)',
  muted: 'var(--ui-text-secondary)',
  faint: 'var(--ui-text-tertiary)',
  stroke: 'var(--ui-stroke-secondary)',
  strokeFaint: 'var(--ui-stroke-tertiary)',
  accent: 'var(--ui-accent)',
  problem: 'var(--ui-red)',
  live: 'var(--ui-status-warning)',
  selected: 'var(--ui-row-active-background)',
  surface: 'var(--ui-bg-elevated)',
  code: 'var(--ui-inline-code-background)',
  mono: 'var(--font-mono, ui-monospace, monospace)'
}
const S = {
  card: { border: '1px solid ' + T.stroke, borderRadius: 8, padding: 14, minWidth: 0 },
  cardTitle: { fontSize: 13, fontWeight: 600, margin: 0 },
  muted: { color: T.muted, fontSize: 12 },
  mono: { fontFamily: T.mono, fontVariantNumeric: 'tabular-nums' },
  num: { fontVariantNumeric: 'tabular-nums' },
  section: { color: T.faint, fontSize: 11, fontWeight: 500, margin: '16px 0 4px' },
  banner: { border: '1px solid ' + T.problem, color: T.problem, borderRadius: 8, padding: '8px 12px', fontSize: 12 }
}
const CSS = `
.a2a-row { cursor: pointer; }
.a2a-row:hover { background: var(--ui-control-hover-background); }
.a2a-plain { appearance: none; background: none; border: 0; padding: 0; margin: 0; font: inherit; color: inherit; text-align: left; cursor: pointer; }
.a2a-plain:focus-visible, .a2a-scroll:focus-visible { outline: 2px solid var(--ui-accent); outline-offset: 2px; border-radius: 3px; }
.a2a-two { display: -webkit-box; -webkit-box-orient: vertical; -webkit-line-clamp: 2; overflow: hidden; overflow-wrap: anywhere; }
.a2a-node * { touch-action: none; } /* on the shapes: it has no effect on their <g> */
.a2a-node { cursor: grab; -webkit-user-select: none; user-select: none; outline: none; }
.a2a-node[data-dragging] { cursor: grabbing; }
.a2a-node:focus-visible .a2a-ring { stroke: var(--ui-accent); stroke-width: 3; }
.a2a-hidden { position: absolute; width: 1px; height: 1px; margin: -1px; overflow: hidden; clip-path: inset(50%); white-space: nowrap; }
`

// ── formatting ───────────────────────────────────────────────────────────────
function fmtDuration(seconds) {
  if (seconds === null || seconds === undefined || !isFinite(seconds)) return '-'
  if (seconds < 60) return seconds.toFixed(1) + 's'
  const s = Math.floor(seconds)
  const pad = n => String(n).padStart(2, '0')
  if (s < 3600) return Math.floor(s / 60) + 'm' + pad(s % 60) + 's'
  if (s < 86400) return Math.floor(s / 3600) + 'h' + pad(Math.floor((s % 3600) / 60)) + 'm'
  return Math.floor(s / 86400) + 'd' + pad(Math.floor((s % 86400) / 3600)) + 'h'
}

function fmtTime(ts, withDate, seconds) {
  if (ts === null || ts === undefined) return '-'
  const d = new Date(ts * 1000)
  const time = d.toLocaleTimeString(undefined, Object.assign({ hour: '2-digit', minute: '2-digit' }, seconds ? { second: '2-digit' } : null))
  const today = new Date().toDateString() === d.toDateString()
  return withDate || !today ? d.toLocaleDateString(undefined, { month: 'short', day: 'numeric' }) + ' ' + time : time
}

function plural(n, one, many) {
  return n + ' ' + (n === 1 ? one : many || one + 's')
}

function windowLabel(span) {
  const found = WINDOWS.find(w => w[0] === span)
  return found ? found[1] : span
}

/** What a state is called on the page. `question`: "open", "answered" or null. */
export function stateLabel(state, question) {
  if (state === 'input-required') return question === 'answered' ? 'question, answered' : 'question'
  if (state === 'sent') return 'unknown outcome'
  if (state === 'undelivered') return 'not delivered'
  return state
}

export function stateVariant(state, question) {
  if (state === 'input-required') return question === 'answered' ? 'outline' : 'warn'
  if (LIVE_STATES.has(state)) return 'warn'
  if (DONE_STATES.has(state)) return 'success'
  return PROBLEM_STATES.has(state) ? 'destructive' : 'outline'
}

/** The request without its standing opening: who consented and "read-only" become tags. */
export function summarizeRequest(text) {
  let rest = String(text || '').trim()
  let consent = null
  let readOnly = false
  const cut = (pattern, use) => {
    const m = pattern.exec(rest)
    const left = m ? rest.slice(m[0].length).trim() : ''
    if (!m || !left) return
    if (use) use(m)
    rest = left[0].toUpperCase() + left.slice(1)
  }
  cut(/^RELAY\b[^]{0,300}?\bTEXT:\s*/)
  // A tag only for what the request says: a name for the consent, "read-only" as a statement of its own.
  cut(/^[Cc]onsent:\s*(?!(?:[Nn]one|NONE|[Nn]ot?|NOT?|Pending|Missing|Unknown|Awaiting|Waiting|Required|Needed|Given|Yes)\b)(\p{Lu}[\p{L}\p{N}_-]{0,39})(?=[\s.,;:—–-]|$)[\s.,;:—–-]*/u, m => (consent = m[1]))
  cut(/^read[- ]?only\b(?:[\s,:;(—–-]*(?:please\s+)?(?:change\s+nothing|do not change\s+anything|modify\s+nothing)(?!\s+(?:except|but|besides|other)\b)\)?[\s.,;:—–-]*|\s*[.,;:—–]+\s*|\s+-\s+)/i, () => (readOnly = true))
  cut(/^(?:goal|request|task)\s*:\s*/i)
  return { consent, readOnly, text: rest }
}

// ── replies as text blocks ───────────────────────────────────────────────────
/** The blocks of a reply: headings, lists, code, tables (kept as they are) and paragraphs. A small part
 *  of Markdown on purpose: links, images and HTML stay plain text, because a peer wrote them. */
export function parseBlocks(text) {
  const lines = String(text || '').split('\n')
  const blocks = []
  let para = []
  const flush = () => {
    if (para.length) blocks.push({ type: 'p', text: para.join('\n') })
    para = []
  }
  for (let i = 0; i < lines.length; i++) {
    const line = lines[i]
    const heading = /^#{1,6}\s+(.+?)\s*#*$/.exec(line)
    const item = /^(\s*)(?:[-*+•]|(\d{1,4})[.)])\s+(.+)$/.exec(line)
    if (/^\s*```/.test(line)) {
      flush()
      const code = []
      while (++i < lines.length && !/^\s*```\s*$/.test(lines[i])) code.push(lines[i])
      blocks.push({ type: 'code', text: code.join('\n') })
    } else if (/^\s*\|/.test(line)) {
      flush()
      const table = [line]
      while (i + 1 < lines.length && /^\s*\|/.test(lines[i + 1])) table.push(lines[++i])
      blocks.push({ type: 'code', text: table.join('\n') })
    } else if (heading) {
      flush()
      blocks.push({ type: 'h', text: heading[1] })
    } else if (item) {
      flush()
      const last = blocks[blocks.length - 1]
      const entry = { text: item[3], mark: item[2] ? item[2] + '.' : '•', depth: Math.min(3, Math.floor(item[1].length / 2)) }
      if (last && last.type === 'list' && !last.closed) last.items.push(entry)
      else blocks.push({ type: 'list', items: [entry] })
    } else if (!line.trim()) {
      flush()
      const last = blocks[blocks.length - 1]
      const next = lines[i + 1] || ''
      if (last && last.type === 'list' && !/^\s*(?:[-*+•]|\d{1,4}[.)])\s+/.test(next)) last.closed = true
    } else {
      const last = blocks[blocks.length - 1]
      if (!para.length && last && last.type === 'list' && !last.closed && /^\s{2,}/.test(line)) last.items[last.items.length - 1].text += ' ' + line.trim()
      else para.push(line)
    }
  }
  flush()
  return blocks
}

function inline(text) {
  return text.split(/(`[^`\n]+`|\*\*[^*\n]+\*\*)/).map((part, i) => {
    if (i % 2 === 0) return part
    if (part[0] === '`') return h('code', { key: i, style: { fontFamily: T.mono, fontSize: '0.92em', background: T.code, borderRadius: 3, padding: '0 3px' } }, part.slice(1, -1))
    return h('strong', { key: i, style: { fontWeight: 600 } }, part.slice(2, -2))
  })
}

function RichText(props) {
  const blocks = useMemo(() => parseBlocks(props.text), [props.text])
  return h(
    'div',
    { style: { display: 'flex', flexDirection: 'column', gap: 8, fontSize: 13, lineHeight: 1.5, overflowWrap: 'anywhere' }, 'data-a2a': props.name },
    blocks.map((b, i) => {
      if (b.type === 'h') return h('div', { key: i, style: { fontWeight: 600 } }, inline(b.text))
      if (b.type === 'code')
        return h('pre', { key: i, style: { margin: 0, padding: 8, fontFamily: T.mono, fontSize: 11.5, background: T.code, borderRadius: 4, overflowX: 'auto' } }, b.text)
      if (b.type === 'list')
        return h(
          'ul',
          { key: i, style: { listStyle: 'none', margin: 0, padding: 0, display: 'flex', flexDirection: 'column', gap: 3 } },
          b.items.map((item, j) =>
            h(
              'li',
              { key: j, style: { display: 'flex', gap: 6, marginLeft: item.depth * 14 } },
              h('span', { style: { color: T.faint, flex: 'none' } }, item.mark),
              h('span', { style: { minWidth: 0 } }, inline(item.text))
            )
          )
        )
      return h('p', { key: i, style: { margin: 0, whiteSpace: 'pre-wrap' } }, inline(b.text))
    })
  )
}

// ── data ─────────────────────────────────────────────────────────────────────
class ApiError extends Error {}

/** GET a backend route; an `{ok:false}` answer becomes an ApiError carrying the backend's type. */
function getJSON(ctx, path) {
  return ctx.rest(path).then(data => {
    if (data && data.ok) return data
    throw new ApiError(String((data && data.error) || 'unknown'))
  })
}

function errorText(err) {
  if (!err) return null
  if (err instanceof ApiError) return 'The A2A monitor API answered with an error (' + err.message + ').'
  return 'The A2A monitor API is unreachable (' + String((err && err.message) || err) + ').'
}

/** Polls /tasks every POLL_MS through the app's React Query client. React Query skips an interval tick
 *  while the document is hidden, stops when the page unmounts, returns the in-flight promise instead of
 *  starting a second request, and keeps the last good payload in `data` when a later poll fails. Each
 *  request names the version the page has, so an answer without news is a few bytes. */
function useTasks(ctx, since, problems) {
  const held = useRef({ path: '', data: null })
  return useQuery({
    queryKey: [PLUGIN_ID, 'tasks', since, problems],
    queryFn: () => {
      const path = '/tasks?since=' + encodeURIComponent(since) + '&limit=' + LIMIT + '&problems=' + (problems ? '1' : '0')
      const have = held.current.path === path ? held.current.data : null
      return getJSON(ctx, path + (have && have.version ? '&known=' + encodeURIComponent(have.version) : '')).then(got => {
        const data = got.unchanged && have ? Object.assign({}, have, { generated_at: got.generated_at, generated_ts: got.generated_ts }) : got
        held.current = { path, data }
        return data
      })
    },
    refetchInterval: POLL_MS,
    refetchIntervalInBackground: false,
    retry: false,
    staleTime: 0,
    placeholderData: previous => previous
  })
}

/** The detail of one call, fetched again whenever `version` (the row's state) changes and, while `live`
 *  (the call is not finished), every DETAIL_POLL_MS so its new lines appear. A NotFound answer is data
 *  here, not an error: the panel says the call is no longer on record. */
function useTask(ctx, key, version, live) {
  return useQuery({
    queryKey: [PLUGIN_ID, 'task', key, version],
    queryFn: () =>
      ctx.rest('/task?key=' + encodeURIComponent(key)).then(data => {
        if (data && (data.ok || data.error === 'NotFound')) return data
        throw new ApiError(String((data && data.error) || 'unknown'))
      }),
    enabled: !!key,
    refetchInterval: live ? DETAIL_POLL_MS : false,
    refetchIntervalInBackground: false,
    retry: false,
    placeholderData: (previous, query) => (query && query.queryKey[2] === key ? previous : undefined)
  })
}

/** Seconds on the server's clock, ticking every second while `active`. */
function useServerNow(data, receivedAt, active) {
  const [, setTick] = useState(0)
  useEffect(() => {
    if (!active) return undefined
    const id = setInterval(() => setTick(n => n + 1), 1000)
    return () => clearInterval(id)
  }, [active])
  return data ? data.generated_ts + (Date.now() - receivedAt) / 1000 : Date.now() / 1000
}

/** The width of the element `ref` is put on, followed as it changes. */
function useWidth(initial) {
  const [width, setWidth] = useState(initial)
  const observer = useRef(null)
  const ref = useCallback(el => {
    if (observer.current) observer.current.disconnect()
    observer.current = null
    if (!el) return
    const read = () => {
      const w = Math.round(el.getBoundingClientRect().width)
      if (w) setWidth(w)
    }
    read()
    observer.current = new ResizeObserver(read)
    observer.current.observe(el)
  }, [])
  return [ref, width]
}

/** A choice kept across visits in the plugin's own storage. */
function useStored(ctx, key, initial, valid) {
  const [value, setValue] = useState(() => {
    const kept = ctx.storage.get(key, initial)
    return valid(kept) ? kept : initial
  })
  const set = useCallback(
    next => {
      setValue(next)
      ctx.storage.set(key, next)
    },
    [ctx, key]
  )
  return [value, set]
}

// ── conversations ────────────────────────────────────────────────────────────
/** The rows of one conversation (same caller, peer and context) together, newest call first; a row
 *  without a context stands alone. Groups with an open call come first, then the latest. */
export function groupRows(rows) {
  const groups = new Map()
  rows.forEach(r => {
    const id = r.context_id ? 'c\u0000' + r.caller + '\u0000' + r.peer + '\u0000' + r.context_id : 'k\u0000' + r.key
    if (!groups.has(id)) groups.set(id, { id, rows: [] })
    groups.get(id).rows.push(r)
  })
  const out = Array.from(groups.values())
  out.forEach(g => {
    g.rows.sort((a, b) => b.start_ts - a.start_ts)
    g.latest = g.rows[0]
    g.first = g.rows[g.rows.length - 1]
    g.open = g.rows.some(r => r.state === 'open')
    g.problems = g.rows.filter(r => r.problem).length
    g.turn = g.rows.find(r => r.turn) || null
  })
  return out.sort((a, b) => b.open - a.open || b.latest.start_ts - a.latest.start_ts)
}

function turnText(row) {
  if (!row || !row.turn) return null
  return row.turn > row.turn_limit ? 'turn limit of ' + row.turn_limit + ' reached' : 'turn ' + row.turn + ' of ' + row.turn_limit
}

function matches(row, words) {
  if (!words.length) return true
  const text = [row.caller, row.peer, row.request, row.error, row.progress, row.task_id, row.rpc_id, row.context_id, stateLabel(row.state, row.question)].join(' ').toLowerCase()
  return words.every(w => text.includes(w))
}

// What happens next to a result that was not delivered, by the row's `delivery`.
const NEXT = {
  chat: 'Open the chat to receive it.',
  retry: 'The gateway keeps trying to deliver it.',
  'given-up': 'The gateway gave up delivering it; the answer is on the A2A page.'
}

// ── the chat of a call ───────────────────────────────────────────────────────
/** Opens the chat that made the call. A result that waits for that chat is delivered when it opens. */
function openChat(item) {
  try {
    Promise.resolve(host.openSession(item.session, { profile: item.session_profile })).catch(err => host.notifyError(err, 'The chat could not be opened.'))
  } catch (err) {
    host.notifyError(err, 'The chat could not be opened.')
  }
}

// ── pieces ───────────────────────────────────────────────────────────────────
function Stat(props) {
  const color = props.tone === 'problem' ? T.problem : props.tone === 'live' ? T.live : T.text
  return h(
    'div',
    { style: { minWidth: 0 } },
    h('dt', { style: { color: T.faint, fontSize: 11 } }, props.label),
    h('dd', { style: Object.assign({ margin: 0, fontSize: 18, fontWeight: 600, color }, S.num) }, props.value)
  )
}

function SummaryStrip(props) {
  const s = props.data.summary
  const questions = s.questions || 0
  return h(
    'dl',
    { style: { display: 'flex', flexWrap: 'wrap', gap: '10px 32px', margin: 0 }, 'data-a2a': 'summary' },
    h(Stat, { label: 'Calls, ' + windowLabel(props.since), value: String(s.matching) }),
    h(Stat, { label: 'Open now', value: String(s.open.length), tone: s.open.length ? 'live' : null }),
    h(Stat, { label: 'Problems', value: String(s.problems), tone: s.problems ? 'problem' : null }),
    h(Stat, { label: 'Questions waiting', value: String(questions), tone: questions ? 'live' : null }),
    s.unknown ? h(Stat, { label: 'Unknown outcome', value: String(s.unknown) }) : null,
    props.data.refused_files ? h(Stat, { label: 'Refused files', value: String(props.data.refused_files) }) : null,
    h(Stat, { label: 'Usual duration', value: fmtDuration(s.median_duration_s) })
  )
}

function StateBadge(props) {
  const row = props.row
  return h(
    'span',
    { style: { display: 'inline-flex', alignItems: 'center', gap: 4 } },
    h(Badge, { variant: stateVariant(row.state, row.question) }, stateLabel(row.state, row.question)),
    row.resumed ? h('span', { title: 'Resumed after a gateway restart', style: { color: T.faint } }, '*') : null
  )
}

// ── the agent map ────────────────────────────────────────────────────────────
const NODE_R = 18
const DRAG_FROM = 4 // px a pointer moves before a press is a drag, not a click
const KEY_STEP = 15
const MARGIN = { left: 46, right: 46, top: 28, bottom: 40 } // room for a node's circle and its name
const EDGE_COLOR = { idle: T.faint, open: T.live, problem: T.problem }
const ARROWS = { ArrowLeft: [-1, 0, 'left'], ArrowRight: [1, 0, 'right'], ArrowUp: [0, -1, 'up'], ArrowDown: [0, 1, 'down'] }

/** Positions are kept as fractions of the free area, so a layout fits every width of the map. */
const toPx = (f, size) => ({
  x: MARGIN.left + f.x * (size.w - MARGIN.left - MARGIN.right),
  y: MARGIN.top + f.y * (size.h - MARGIN.top - MARGIN.bottom)
})
const clamp01 = n => Math.min(1, Math.max(0, n))
export const toFraction = (p, size) => ({
  x: clamp01((p.x - MARGIN.left) / (size.w - MARGIN.left - MARGIN.right)),
  y: clamp01((p.y - MARGIN.top) / (size.h - MARGIN.top - MARGIN.bottom))
})

const isPlace = p => !!p && typeof p === 'object' && [p.x, p.y].every(n => typeof n === 'number' && n >= 0 && n <= 1)

/** Where each agent is: its kept place, else (nothing kept) the busiest agent in the middle and the
 *  others around it, else the free place farthest from the agents already placed. */
export function placeAgents(agents, edges, kept) {
  const pos = {}
  agents.forEach(name => {
    if (Object.hasOwn(kept, name) && isPlace(kept[name])) pos[name] = kept[name]
  })
  const free = agents.filter(name => !pos[name])
  if (free.length === agents.length) {
    const links = name => edges.filter(e => (e.caller === name) !== (e.peer === name)).length
    const hub = agents.slice().sort((a, b) => links(b) - links(a) || (a < b ? -1 : 1))[0]
    const around = agents.filter(name => name !== hub)
    if (hub) pos[hub] = { x: 0.5, y: 0.5 }
    around.forEach((name, i) => {
      const a = -Math.PI / 2 + (2 * Math.PI * (i + (around.length % 2 ? 0 : 0.5))) / around.length
      pos[name] = { x: 0.5 + 0.5 * Math.cos(a), y: 0.5 + 0.5 * Math.sin(a) }
    })
    return pos
  }
  free.forEach(name => {
    let best = null
    for (let x = 0; x <= 1; x += 0.125)
      for (let y = 0; y <= 1; y += 0.25) {
        const room = Math.min(...Object.values(pos).map(p => Math.hypot((p.x - x) * 2, p.y - y)))
        if (!best || room > best.room) best = { room, x, y }
      }
    pos[name] = { x: best.x, y: best.y }
  })
  return pos
}

function edgeGeometry(a, b, curved) {
  const dx = b.x - a.x
  const dy = b.y - a.y
  const len = Math.hypot(dx, dy) || 1
  const bend = curved ? 24 : 0
  const q = { x: (a.x + b.x) / 2 - (dy / len) * bend, y: (a.y + b.y) / 2 + (dx / len) * bend }
  const toward = (p, gap) => {
    const l = Math.hypot(q.x - p.x, q.y - p.y) || 1
    const d = gap + 18 * Math.max(0, Math.min(1, ((q.y - p.y) / l - 0.6) * 4)) // from below: clear of the name
    return { x: p.x + ((q.x - p.x) / l) * d, y: p.y + ((q.y - p.y) / l) * d }
  }
  const s = toward(a, NODE_R + 2)
  const e = toward(b, NODE_R + 6)
  const n = v => v.toFixed(1)
  return {
    d: 'M' + n(s.x) + ' ' + n(s.y) + ' Q' + n(q.x) + ' ' + n(q.y) + ' ' + n(e.x) + ' ' + n(e.y),
    // At 0.6 of the way: nearer the agent called, where fewer connections cross.
    lx: 0.16 * s.x + 0.48 * q.x + 0.36 * e.x,
    ly: 0.16 * s.y + 0.48 * q.y + 0.36 * e.y
  }
}

const isLayout = v => !!v && typeof v === 'object' && !Array.isArray(v)
const wantsStillness = () => typeof matchMedia === 'function' && matchMedia('(prefers-reduced-motion: reduce)').matches

function AgentMap(props) {
  const { agents, edges, ctx, onPick } = props
  const [box, width] = useWidth(560)
  const size = { w: Math.max(260, width), h: width < 480 ? 290 : 320 }
  const [kept, setKept] = useStored(ctx, 'layout', {}, isLayout)
  const [moving, setMoving] = useState(null) // the node being dragged and where it is
  const [said, setSaid] = useState('')
  const press = useRef(null)
  const justDragged = useRef(false)
  const svg = useRef(null)
  const still = useMemo(wantsStillness, [])
  // A finger on an agent drags it, also in a browser that ignores touch-action inside an SVG and would
  // scroll the page (which cancels the drag).
  useEffect(() => {
    const el = svg.current
    const hold = ev => press.current && ev.cancelable && ev.preventDefault()
    el.addEventListener('touchmove', hold, { passive: false })
    return () => el.removeEventListener('touchmove', hold)
  }, [])

  const placed = useMemo(() => placeAgents(agents, edges, kept), [agents.join('\u0000'), edges.length, kept])
  const pos = {}
  agents.forEach(name => (pos[name] = toPx(moving && moving.name === name ? moving.at : placed[name], size)))
  // Every agent's place is kept with the first move, so nothing else shifts when the traffic changes.
  const keep = (name, at) => setKept(Object.assign({}, kept, placed, { [name]: at }))

  const drag = {
    onPointerDown: (ev, name) => {
      justDragged.current = false
      if (ev.button !== 0 || !ev.isPrimary) return
      const rect = svg.current.getBoundingClientRect()
      press.current = { id: ev.pointerId, name, x: ev.clientX, y: ev.clientY, from: pos[name], scale: rect.width ? size.w / rect.width : 1, at: null }
      ev.currentTarget.setPointerCapture(ev.pointerId)
    },
    onPointerMove: ev => {
      const p = press.current
      if (!p || p.id !== ev.pointerId) return
      const dx = ev.clientX - p.x
      const dy = ev.clientY - p.y
      if (!p.at && Math.hypot(dx, dy) < DRAG_FROM) return
      p.at = toFraction({ x: p.from.x + dx * p.scale, y: p.from.y + dy * p.scale }, size)
      setMoving({ name: p.name, at: p.at })
    },
    onPointerUp: ev => {
      const p = press.current
      if (!p || p.id !== ev.pointerId) return
      press.current = null
      if (!p.at) return
      justDragged.current = true // the click that ends a drag is not a choice
      setMoving(null)
      keep(p.name, p.at)
    },
    onPointerCancel: ev => {
      if (!press.current || press.current.id !== ev.pointerId) return
      press.current = null
      setMoving(null)
    }
  }
  const onKey = (ev, name) => {
    const arrow = ARROWS[ev.key]
    if (arrow) {
      ev.preventDefault()
      const at = toFraction({ x: pos[name].x + arrow[0] * KEY_STEP, y: pos[name].y + arrow[1] * KEY_STEP }, size)
      const same = Math.abs(at.x - placed[name].x) < 1e-9 && Math.abs(at.y - placed[name].y) < 1e-9
      setSaid(same ? name + ' is at the edge' : name + ' moved ' + arrow[2])
      if (!same) keep(name, at)
    } else if (ev.key === 'Enter' || ev.key === ' ') {
      ev.preventDefault()
      onPick(props.selected === name ? '' : name)
    }
  }

  const pairs = new Set(edges.map(e => e.caller + '\u0000' + e.peer))
  const busy = new Set()
  edges.forEach(e => e.open && busy.add(e.caller).add(e.peer))
  const drawn = edges
    .filter(e => pos[e.caller] && pos[e.peer])
    .map(e => {
      const a = pos[e.caller]
      const self = e.caller === e.peer
      const g = self
        ? { d: 'M' + (a.x - 9) + ' ' + (a.y - NODE_R + 2) + ' C' + (a.x - 34) + ' ' + (a.y - 60) + ' ' + (a.x + 34) + ' ' + (a.y - 60) + ' ' + (a.x + 9) + ' ' + (a.y - NODE_R - 4), lx: a.x, ly: a.y - 48 }
        : edgeGeometry(a, pos[e.peer], pairs.has(e.peer + '\u0000' + e.caller))
      return { e, g, id: e.caller + '\u0000' + e.peer, kind: e.open ? 'open' : e.last_problem ? 'problem' : 'idle' }
    })
  const faded = e => props.selected && e.caller !== props.selected && e.peer !== props.selected
  const marker = kind =>
    h(
      'marker',
      { key: kind, id: 'a2a-monitor-arrow-' + kind, viewBox: '0 0 10 10', refX: 8, refY: 5, markerWidth: 7, markerHeight: 7, orient: 'auto-start-reverse' },
      h('path', { d: 'M0 0 L10 5 L0 10 z', style: { fill: EDGE_COLOR[kind] } })
    )

  return h(
    'div',
    { ref: box, style: { position: 'relative', minWidth: 0 } },
    h(
      'svg',
      {
        ref: svg,
        viewBox: '0 0 ' + size.w + ' ' + size.h,
        role: 'group',
        style: { width: '100%', height: 'auto', aspectRatio: size.w + ' / ' + size.h, display: 'block' },
        'aria-label': 'Agent map: ' + plural(agents.length, 'agent') + ', ' + plural(edges.length, 'connection')
      },
      h('defs', null, marker('idle'), marker('open'), marker('problem')),
      drawn.map(({ e, g, id, kind }) =>
        h(
          'path',
          {
            key: id,
            d: g.d,
            fill: 'none',
            strokeWidth: e.open ? 2.2 : 1.5,
            strokeDasharray: e.open ? '6 5' : undefined,
            markerEnd: 'url(#a2a-monitor-arrow-' + kind + ')',
            'data-edge-kind': kind,
            style: { stroke: EDGE_COLOR[kind], opacity: faded(e) ? 0.3 : 1 }
          },
          e.open && !still ? h('animate', { attributeName: 'stroke-dashoffset', from: '22', to: '0', dur: '0.9s', repeatCount: 'indefinite' }) : null
        )
      ),
      drawn.map(({ e, g, id }) => {
        const label = String(e.total) + (e.open ? ' · ' + e.open + ' open' : '')
        const w = label.length * 6.2 + 10
        return h(
          'g',
          { key: id, style: { opacity: faded(e) ? 0.4 : 1 }, 'data-edge': e.caller + '>' + e.peer },
          h(
            'title',
            null,
            e.caller + ' → ' + e.peer + ': ' + plural(e.total, 'call') + ', ' + e.open + ' open now, ' + plural(e.problems, 'problem') +
              (e.last_state ? '; last one ' + stateLabel(e.last_state) + ', ' + fmtTime(e.last_start_ts, true) : '')
          ),
          h('rect', { x: g.lx - w / 2, y: g.ly - 8, width: w, height: 16, rx: 8, style: { fill: T.surface, stroke: T.strokeFaint } }),
          h('text', { x: g.lx, y: g.ly + 4, textAnchor: 'middle', style: { fill: e.open ? T.live : T.muted, fontSize: 11 } }, label)
        )
      }),
      agents.map(name => {
        const selected = props.selected === name
        return h(
          'g',
          {
            key: name,
            className: 'a2a-node',
            'data-agent': name,
            'data-dragging': moving && moving.name === name ? '' : undefined,
            transform: 'translate(' + pos[name].x.toFixed(1) + ' ' + pos[name].y.toFixed(1) + ')',
            tabIndex: 0,
            role: 'button',
            'aria-pressed': selected,
            'aria-label': name,
            'aria-describedby': 'a2a-monitor-map-help',
            onPointerDown: ev => drag.onPointerDown(ev, name),
            onPointerMove: drag.onPointerMove,
            onPointerUp: drag.onPointerUp,
            onPointerCancel: drag.onPointerCancel,
            onClick: () => {
              if (!justDragged.current) onPick(selected ? '' : name)
              justDragged.current = false
            },
            onKeyDown: ev => onKey(ev, name)
          },
          busy.has(name)
            ? h('circle', { r: NODE_R + 4, fill: 'none', strokeWidth: 2, style: { stroke: T.live } }, still ? null : h('animate', { attributeName: 'stroke-opacity', values: '1;0.2;1', dur: '1.6s', repeatCount: 'indefinite' }))
            : null,
          h('circle', { r: NODE_R, className: 'a2a-ring', strokeWidth: selected ? 2.5 : 1.5, style: { fill: T.surface, stroke: selected ? T.accent : undefined }, stroke: 'currentColor', strokeOpacity: selected ? 1 : 0.35 }),
          h('text', { y: 4, textAnchor: 'middle', style: { fill: T.text, fontSize: 11, fontWeight: 600 } }, name.slice(0, 2).toUpperCase()),
          h('text', { y: NODE_R + 14, textAnchor: 'middle', style: { fill: selected ? T.text : T.muted, fontSize: 11 } }, name.length > 16 ? name.slice(0, 15) + '…' : name)
        )
      })
    ),
    h(
      'div',
      { style: Object.assign({ display: 'flex', flexWrap: 'wrap', alignItems: 'center', gap: '4px 16px', marginTop: 6 }, S.muted) },
      h('span', { id: 'a2a-monitor-map-help' }, 'Drag an agent or use the arrow keys to move it; click it to see only its calls.'),
      Object.keys(kept).length ? h(Button, { variant: 'ghost', size: 'xs', onClick: () => (setKept({}), setSaid('Layout reset')) }, 'Reset layout') : null
    ),
    h('div', { className: 'a2a-hidden', 'aria-live': 'polite', 'data-a2a': 'said' }, said)
  )
}

const TH = { textAlign: 'left', fontWeight: 500, color: T.faint, fontSize: 11, padding: '6px 8px', borderBottom: '1px solid ' + T.stroke, whiteSpace: 'nowrap' }
const TD = { padding: '7px 8px', borderBottom: '1px solid ' + T.strokeFaint, verticalAlign: 'top', fontSize: 12 }
const NUM = { textAlign: 'right', whiteSpace: 'nowrap', fontVariantNumeric: 'tabular-nums' }

function AgentList(props) {
  const head = (label, title, num) => h('th', { key: label, scope: 'col', title, style: Object.assign({}, TH, num ? NUM : null) }, label)
  return h(
    'table',
    { style: { width: '100%', borderCollapse: 'collapse' }, 'data-a2a': 'agents' },
    h(
      'thead',
      null,
      h('tr', null, head('Agent'), head('Received', 'Calls other agents made to it', true), head('Made', 'Calls it made', true), head('Problems', 'Problems of the calls it received', true), head('Usual time', 'Median duration of the calls it received', true))
    ),
    h(
      'tbody',
      null,
      props.stats.map(a => {
        const selected = props.selected === a.name
        return h(
          'tr',
          { key: a.name, className: 'a2a-row', onClick: () => props.onPick(selected ? '' : a.name), style: { background: selected ? T.selected : undefined } },
          h(
            'td',
            { style: TD },
            h('button', { type: 'button', className: 'a2a-plain', 'aria-pressed': selected, style: { marginRight: 6 } }, a.name),
            a.open ? h('span', { style: { color: T.live, display: 'inline-block', marginRight: 6 } }, a.open + ' open') : null,
            a.questions ? h('span', { style: { color: T.live, display: 'inline-block' } }, plural(a.questions, 'question')) : null
          ),
          h('td', { style: Object.assign({}, TD, NUM) }, a.received || '-'),
          h('td', { style: Object.assign({}, TD, NUM) }, a.made || '-'),
          h('td', { style: Object.assign({}, TD, NUM, a.problems ? { color: T.problem } : null) }, a.problems || '-'),
          h('td', { style: Object.assign({}, TD, NUM) }, fmtDuration(a.median_duration_s))
        )
      })
    )
  )
}

// ── filters ──────────────────────────────────────────────────────────────────
function FilterSelect(props) {
  return h(
    Select,
    { value: props.value || ALL, onValueChange: v => props.onChange(v === ALL || v == null ? '' : v) },
    h(SelectTrigger, { 'aria-label': props.label, style: { minWidth: 130 } }, h(SelectValue, null)),
    h(SelectContent, null, props.options.map(o => h(SelectItem, { key: o[0] || ALL, value: o[0] || ALL }, o[1])))
  )
}

function Filters(props) {
  const f = props.filters
  const set = props.setFilter
  return h(
    'div',
    { style: { display: 'flex', flexWrap: 'wrap', alignItems: 'center', gap: '10px 14px', margin: '10px 0' } },
    h(SearchField, {
      variant: 'box',
      placeholder: 'Search the calls',
      'aria-label': 'Search the calls',
      value: f.search,
      onChange: v => set('search', v),
      onClear: () => set('search', ''),
      escapeClears: true,
      containerClassName: 'min-w-48 flex-1'
    }),
    h(FilterSelect, { label: 'Agent', value: f.agent, onChange: v => set('agent', v), options: [['', 'All agents']].concat(props.agents.map(a => [a, a])) }),
    h(FilterSelect, { label: 'State', value: f.state, onChange: v => set('state', v), options: [['', 'All states']].concat(props.states.map(s => [s, stateLabel(s)])) }),
    h(
      'span',
      { style: { display: 'inline-flex', alignItems: 'center', gap: 6, fontSize: 12, color: T.muted } },
      h(Checkbox, { id: 'a2a-monitor-problems', checked: f.problems, onCheckedChange: c => set('problems', c === true) }),
      h('label', { htmlFor: 'a2a-monitor-problems' }, 'Only problems and open questions')
    )
  )
}

// ── the calls ────────────────────────────────────────────────────────────────
function Tags(props) {
  const s = props.summary
  if (!s.consent && !s.readOnly) return null
  return h(
    Fragment,
    null,
    s.consent ? h(Badge, { variant: 'outline', size: 'xs', title: 'The request says that ' + s.consent + ' consented', style: { marginRight: 5 } }, 'consent ' + s.consent) : null,
    s.readOnly ? h(Badge, { variant: 'outline', size: 'xs', title: 'The request says to change nothing', style: { marginRight: 5 } }, 'read-only') : null
  )
}

function RequestText(props) {
  const s = useMemo(() => summarizeRequest(props.row.request), [props.row.request])
  return h('span', { className: 'a2a-two', title: props.row.request || undefined, 'data-a2a': 'request' }, h(Tags, { summary: s }), s.text || 'No request text on record')
}

/** Under a call: what the peer is doing, asked or answered instead of a result. */
function Under(props) {
  const r = props.row
  const said = r.state === 'open' ? r.progress : r.error
  if (!said) return null
  const text = said.replace(/`|\*\*/g, '')
  return h('span', { className: 'a2a-two', style: { color: r.problem ? T.problem : T.muted, marginTop: 2 }, title: text, 'data-a2a': r.state === 'open' ? 'progress' : 'error' }, text)
}

function edgeOf(row) {
  if (row.problem) return 'inset 3px 0 0 ' + T.problem
  return row.state === 'open' || row.question === 'open' ? 'inset 3px 0 0 ' + T.live : undefined
}

function durationOf(row, now) {
  return row.state === 'open' ? fmtDuration(Math.max(0, now - row.start_ts)) : fmtDuration(row.duration_s)
}

/** The lines the list shows: a conversation of several calls has its own line and, unfolded, one line per
 *  call; a single call is its own line. */
function listItems(groups, unfolded) {
  const items = []
  groups.forEach(g => {
    if (g.rows.length === 1) return items.push({ id: g.latest.key, row: g.latest })
    const open = unfolded.has(g.id)
    items.push({ id: g.id, group: g, row: g.latest, open })
    if (open) g.rows.forEach(row => items.push({ id: row.key, row, inside: true }))
    return undefined
  })
  return items
}

function groupNote(g) {
  return [plural(g.rows.length, 'call'), turnText(g.turn), g.problems ? plural(g.problems, 'problem') : null].filter(Boolean).join(' · ')
}

function CallList(props) {
  const { items, now, selectedKey, onSelect, onFold, phone } = props
  if (!items.length) return h(EmptyState, { title: props.emptyText })
  const act = item => () => (item.group ? onFold(item.id) : onSelect(selectedKey === item.id ? null : item.id))
  const attrs = item => ({
    'data-key': item.group ? undefined : item.id,
    'data-group': item.group ? item.id : undefined,
    'data-state': item.row.state,
    className: 'a2a-row',
    onClick: act(item)
  })
  const look = item => ({ background: !item.group && selectedKey === item.id ? T.selected : undefined, boxShadow: edgeOf(item.row) })
  // The button is what the keyboard and a screen reader use; its click reaches the line's own handler.
  const title = item =>
    h(
      'button',
      Object.assign({ type: 'button', className: 'a2a-plain', style: { display: 'block', width: '100%' } }, item.group ? { 'aria-expanded': item.open } : { 'aria-pressed': selectedKey === item.id }),
      h(RequestText, { row: item.group ? item.group.first : item.row }),
      item.group
        ? h('span', { style: { display: 'block', color: T.muted, marginTop: 2 }, 'data-a2a': 'group-note' }, (item.open ? '▾ ' : '▸ ') + groupNote(item.group))
        : null,
      item.open ? null : h(Under, { row: item.row }),
      item.inside && item.row.turn ? h('span', { style: { display: 'block', color: T.faint, marginTop: 2 } }, turnText(item.row)) : null
    )
  const people = item => (item.inside ? null : item.row.caller + ' → ' + item.row.peer)

  if (phone)
    return h(
      'ul',
      { style: { listStyle: 'none', margin: 0, padding: 0, display: 'flex', flexDirection: 'column', gap: 8 }, 'data-a2a': 'cards' },
      items.map(item =>
        h(
          'li',
          Object.assign({ key: item.id }, attrs(item), {
            style: Object.assign({ border: '1px solid ' + T.stroke, borderRadius: 8, padding: '10px 12px', fontSize: 13, marginLeft: item.inside ? 14 : 0 }, look(item))
          }),
          h(
            'div',
            { style: { display: 'flex', flexWrap: 'wrap', alignItems: 'center', gap: '2px 8px', marginBottom: 6, fontSize: 12 } },
            people(item) ? h('span', { style: { fontWeight: 600, overflowWrap: 'anywhere' } }, people(item)) : null,
            h('span', { style: Object.assign({ color: T.muted }, S.num) }, fmtTime(item.row.start_ts)),
            h('span', { style: Object.assign({ color: item.row.state === 'open' ? T.live : T.muted, marginLeft: 'auto' }, S.num) }, durationOf(item.row, now)),
            h(StateBadge, { row: item.row })
          ),
          title(item)
        )
      )
    )
  return h(
    'table',
    { style: { width: '100%', borderCollapse: 'collapse' }, 'data-a2a': 'table' },
    h('thead', null, h('tr', null, ['Start', 'Caller → agent', 'Request', 'State', 'Duration'].map((c, i) => h('th', { key: c, scope: 'col', style: Object.assign({}, TH, i === 0 ? { paddingLeft: 12 } : i === 4 ? NUM : null) }, c)))),
    h(
      'tbody',
      null,
      items.map(item =>
        h(
          'tr',
          Object.assign({ key: item.id }, attrs(item), { style: look(item) }),
          h('td', { style: Object.assign({}, TD, S.num, { whiteSpace: 'nowrap', paddingLeft: item.inside ? 24 : 12 }) }, fmtTime(item.row.start_ts)),
          h('td', { style: Object.assign({}, TD, { overflowWrap: 'break-word' }) }, people(item)),
          h('td', { style: Object.assign({}, TD, { width: '60%' }) }, title(item)),
          h('td', { style: Object.assign({}, TD, { whiteSpace: 'nowrap' }) }, h(StateBadge, { row: item.row })),
          h('td', { style: Object.assign({}, TD, NUM, { color: item.row.state === 'open' ? T.live : undefined }) }, durationOf(item.row, now))
        )
      )
    )
  )
}

// ── the detail ───────────────────────────────────────────────────────────────
function Field(props) {
  if (props.value === null || props.value === undefined || props.value === '') return null
  return h(
    Fragment,
    null,
    h('dt', { style: { color: T.faint } }, props.label),
    h('dd', { style: Object.assign({ margin: 0, minWidth: 0, overflowWrap: 'anywhere' }, props.mono ? S.mono : null) }, props.value)
  )
}

function Section(props) {
  return h('section', { 'data-a2a': props.name }, h('h4', { style: S.section }, props.title), props.children)
}

/** The peer's answer in the events of a call: the delivered result, else its reply line. */
function answerOf(events) {
  const said = events.filter(e => e.text && (e.event === 'delivered' || e.event === 'reply'))
  return said.find(e => e.event === 'delivered') || said[said.length - 1] || null
}

function DetailPanel(props) {
  const q = useTask(props.ctx, props.row.key, [props.row.state, props.row.question, props.row.duration_s, props.row.notes.length].join('|'), LIVE_STATES.has(props.row.state))
  const close = useRef(null)
  useEffect(() => {
    const before = document.activeElement
    if (props.cover && close.current) close.current.focus()
    return () => {
      if (props.cover && before && before.isConnected) before.focus()
    }
  }, [props.cover])
  const found = q.data && q.data.ok ? q.data : null
  const row = Object.assign({}, props.row, found && found.row)
  const events = found ? found.events : null
  const asked = events && events.find(e => e.event === 'request' && e.text)
  const answer = events && answerOf(events)
  const failed = row.problem && row.error
  const answerText = answer ? answer.text : row.question && row.error // the question, also while the events load
  const shown = new Set([asked, answer])

  let timeline
  if (q.data && !q.data.ok) timeline = h('div', { style: S.muted }, 'This call is no longer on record.')
  else if (q.error) timeline = h('div', { style: { color: T.problem, fontSize: 12 } }, 'The events could not be loaded (' + String(q.error.message || q.error) + ').')
  else if (!events) timeline = h('div', { style: S.muted }, 'Loading…')
  else
    timeline = h(
      'ol',
      { style: { listStyle: 'none', margin: 0, padding: 0, display: 'flex', flexDirection: 'column', gap: 8 }, 'data-a2a': 'events' },
      events.map((ev, i) =>
        h(
          'li',
          { key: i, style: { borderLeft: '2px solid ' + T.stroke, paddingLeft: 8, fontSize: 12 } },
          h(
            'div',
            { style: { display: 'flex', flexWrap: 'wrap', alignItems: 'center', gap: 8 } },
            h('span', { style: Object.assign({ color: T.faint }, S.num) }, fmtTime(ev.ts, false, true)),
            h('span', { style: { fontWeight: 600 } }, ev.event),
            h('span', { style: { color: T.muted } }, ev.profile ? ev.side + ' ' + ev.profile : ev.side || ''),
            ev.state ? h(Badge, { variant: stateVariant(ev.state, row.question) }, stateLabel(ev.state)) : null
          ),
          ev.text && !shown.has(ev) && ev.text !== (asked && asked.text) && ev.text !== (answer && answer.text)
            ? h('div', { style: { color: T.muted, whiteSpace: 'pre-wrap', overflowWrap: 'anywhere', marginTop: 2 } }, ev.text)
            : null
        )
      )
    )

  const answerTitle = row.state === 'input-required' ? (row.question === 'answered' ? 'Question, answered in a later call' : 'Question') : 'Answer'
  return h(
    'aside',
    { 'aria-label': 'Call from ' + row.caller + ' to ' + row.peer, role: props.cover ? 'dialog' : undefined, 'data-a2a': 'detail', style: props.style },
    h(
      'div',
      { style: { display: 'flex', alignItems: 'flex-start', justifyContent: 'space-between', gap: 8 } },
      h(
        'div',
        { style: { minWidth: 0 } },
        h('h3', { style: { fontSize: 15, fontWeight: 600, margin: '2px 0 6px', overflowWrap: 'anywhere' } }, row.caller + ' → ' + row.peer),
        h(
          'div',
          { style: Object.assign({ display: 'flex', flexWrap: 'wrap', alignItems: 'center', gap: '4px 8px' }, S.muted) },
          h(StateBadge, { row }),
          h('span', { style: S.num }, fmtTime(row.start_ts, true)),
          h('span', { style: S.num }, row.state === 'open' ? 'open for ' + durationOf(row, props.now) : fmtDuration(row.duration_s)),
          turnText(row) ? h('span', null, turnText(row)) : null
        )
      ),
      h(Button, { ref: close, variant: 'ghost', size: 'sm', onClick: props.onClose, 'aria-label': 'Close the detail' }, 'Close')
    ),
    row.session && row.session_profile
      ? h(
          'div',
          { style: { marginTop: 10 } },
          h(Button, { size: 'sm', variant: 'secondary', onClick: () => openChat(row) }, 'Open chat'),
          NEXT[row.delivery] ? h('div', { style: Object.assign({ marginTop: 4 }, S.muted) }, NEXT[row.delivery]) : null
        )
      : null,
    failed
      ? h(Section, { title: 'Problem', name: 'problem' }, h('div', { style: { color: T.problem, fontSize: 13, whiteSpace: 'pre-wrap', overflowWrap: 'anywhere' } }, row.error))
      : null,
    row.state === 'open' && row.progress ? h(Section, { title: 'Latest progress', name: 'latest' }, h(RichText, { text: row.progress, name: 'progress-text' })) : null,
    answerText && answerText !== failed ? h(Section, { title: answerTitle, name: 'answer' }, h(RichText, { text: answerText, name: 'answer-text' })) : null,
    h(Section, { title: 'Request', name: 'asked' }, h(RichText, { text: (asked && asked.text) || row.request || 'No request text on record', name: 'request-text' })),
    row.notes.length ? h(Section, { title: 'Chain notes' }, h('ul', { style: { margin: 0, paddingLeft: 18, fontSize: 12 } }, row.notes.map((n, i) => h('li', { key: i }, n)))) : null,
    h(Section, { title: 'Events' }, timeline),
    h(
      Section,
      { title: 'Identifiers' },
      h(
        'dl',
        { style: { display: 'grid', gridTemplateColumns: 'max-content minmax(0, 1fr)', gap: '4px 12px', margin: 0, fontSize: 12 } },
        h(Field, { label: 'Mode', value: row.mode === '-' ? null : row.mode }),
        h(Field, { label: 'Task', value: row.task_id, mono: true }),
        h(Field, { label: 'Request', value: row.rpc_id, mono: true }),
        h(Field, { label: 'Conversation', value: row.context_id, mono: true }),
        h(Field, { label: 'Message', value: row.message_id, mono: true }),
        h(Field, { label: 'Lines joined by', value: row.link.join(', ') })
      )
    )
  )
}

// ── page ─────────────────────────────────────────────────────────────────────
const isView = v => v === 'conversations' || v === 'calls'
const isWindow = v => WINDOWS.some(w => w[0] === v)

export function A2AMonitorPage(props) {
  const ctx = props.ctx
  useEffect(() => {
    look.open += 1
    look.pending = true
    return () => void (look.open -= 1)
  }, [])
  const [box, width] = useWidth(1200)
  const phone = width < PHONE_BELOW
  const beside = width >= SIDE_BY_SIDE_FROM
  const [since, setSince] = useStored(ctx, 'window', '24h', isWindow)
  const [view, setView] = useStored(ctx, 'view', 'conversations', isView)
  const [filters, setFilters] = useState({ agent: '', state: '', problems: false, search: '' })
  const [selectedKey, setSelectedKey] = useState(null)
  const [unfolded, setUnfolded] = useState(() => new Set())
  const polled = useTasks(ctx, since, filters.problems)
  const data = polled.data
  const setFilter = (name, value) => setFilters(prev => Object.assign({}, prev, { [name]: value }))
  const pickAgent = name => setFilter('agent', name)
  const fold = id =>
    setUnfolded(prev => {
      const next = new Set(prev)
      if (!next.delete(id)) next.add(id)
      return next
    })

  const rows = data ? data.rows : null
  const items = useMemo(() => {
    if (!rows) return []
    const words = filters.search.toLowerCase().split(/\s+/).filter(Boolean)
    const kept = rows.filter(r => (!filters.agent || r.caller === filters.agent || r.peer === filters.agent) && (!filters.state || r.state === filters.state) && matches(r, words))
    const groups = view === 'calls' ? groupRows(kept.map(r => Object.assign({}, r, { context_id: null }))) : groupRows(kept)
    return listItems(groups, unfolded)
  }, [rows, filters.agent, filters.state, filters.search, view, unfolded])
  const states = useMemo(() => (rows ? Array.from(new Set(rows.map(r => r.state))).sort() : []), [rows])

  // The chosen call stays in view when a filter or the window no longer includes it.
  const lastRow = useRef(null)
  const inRows = rows && selectedKey ? rows.find(r => r.key === selectedKey) : null
  if (inRows) lastRow.current = inRows
  const selected = selectedKey ? inRows || (lastRow.current && lastRow.current.key === selectedKey ? lastRow.current : null) : null
  const close = useCallback(() => setSelectedKey(null), [])
  useEffect(() => {
    if (!selected) return undefined
    const onKey = ev => {
      if (ev.key !== 'Escape' || ev.defaultPrevented || (ev.target && ev.target.tagName === 'INPUT')) return
      close()
    }
    window.addEventListener('keydown', onKey)
    return () => window.removeEventListener('keydown', onKey)
  }, [!!selected, close])

  const now = useServerNow(data, polled.dataUpdatedAt || Date.now(), !!rows && rows.some(r => r.state === 'open'))
  const error = errorText(polled.error)
  const pad = phone ? 12 : 20

  const header = h(
    'div',
    { style: { display: 'flex', flexWrap: 'wrap', alignItems: 'center', justifyContent: 'space-between', gap: '8px 16px' } },
    h(
      'div',
      null,
      h('h2', { style: { fontSize: 18, fontWeight: 600, margin: 0 } }, 'A2A calls'),
      data
        ? h(
            'div',
            { style: Object.assign({ display: 'inline-flex', alignItems: 'center', gap: 6 }, S.muted), title: 'Checked every 2 seconds while this page is visible' },
            h(StatusDot, { tone: error ? 'warn' : 'good' }),
            h('span', { style: S.num }, (error ? 'Last updated ' : 'Updated ') + fmtTime(data.generated_ts, false, true))
          )
        : null
    ),
    h(SegmentedControl, { options: WINDOWS.map(w => ({ id: w[0], label: w[0] })), value: since, onChange: v => setSince(v || '24h') })
  )

  let body
  if (!data)
    body = error
      ? h(ErrorState, { title: 'A2A monitor unreachable', description: error + ' Check that the a2a-monitor plugin is enabled for this agent.' })
      : h(EmptyState, { title: 'Loading…' })
  else {
    const cards = { display: 'grid', gridTemplateColumns: width >= 860 && !(selected && beside && width < 1360) ? 'minmax(0, 1fr) minmax(0, 1fr)' : 'minmax(0, 1fr)', gap: 16 }
    const hidden = data.summary.matching - data.rows.filter(r => r.state !== 'open').length - data.summary.open.length
    body = h(
      Fragment,
      null,
      error ? h('div', { style: S.banner, role: 'status' }, error + ' Showing the data of ' + fmtTime(data.generated_ts) + '.') : null,
      h(SummaryStrip, { data, since }),
      data.agents.length
        ? h(
            'div',
            { style: cards },
            h('section', { style: S.card, 'aria-label': 'Agent map', 'data-a2a': 'map' }, h(AgentMap, { ctx, agents: data.agents, edges: data.edges, selected: filters.agent, onPick: pickAgent })),
            h('section', { style: S.card, 'aria-label': 'Agents' }, h(AgentList, { stats: data.agent_stats || [], selected: filters.agent, onPick: pickAgent }))
          )
        : null,
      h(
        'section',
        { style: phone ? { minWidth: 0 } : S.card, 'aria-label': 'Calls' },
        h(
          'div',
          { style: { display: 'flex', flexWrap: 'wrap', alignItems: 'center', justifyContent: 'space-between', gap: 10 } },
          h('h3', { style: S.cardTitle }, 'Calls'),
          h(SegmentedControl, { options: [{ id: 'conversations', label: 'By conversation' }, { id: 'calls', label: 'One by one' }], value: view, onChange: v => isView(v) && setView(v) })
        ),
        h(Filters, { filters, setFilter, agents: data.agents, states }),
        h(CallList, {
          items,
          now,
          phone,
          selectedKey,
          onSelect: setSelectedKey,
          onFold: fold,
          emptyText: data.rows.length ? 'No call matches these filters.' : filters.problems ? 'No problems and no open questions in the ' + windowLabel(since) + '.' : 'No A2A calls in the ' + windowLabel(since) + '.'
        }),
        hidden > 0 ? h('div', { style: Object.assign({ marginTop: 8 }, S.muted) }, 'Only the newest ' + LIMIT + ' of ' + data.summary.matching + ' calls are listed and searched.') : null
      )
    )
  }

  const cover = !!selected && !beside
  const panelBase = { boxSizing: 'border-box', overflow: 'auto', padding: pad, borderLeft: phone ? undefined : '1px solid ' + T.stroke }
  const panelStyle = beside
    ? Object.assign({ flex: '0 0 420px', height: '100%' }, panelBase)
    : Object.assign({ position: 'absolute', zIndex: 5, top: 0, bottom: 0, right: 0, width: phone ? '100%' : 'min(460px, 100%)', background: T.surface, boxShadow: phone ? undefined : '0 0 24px ' + T.stroke }, panelBase)
  return h(
    'div',
    { ref: box, style: { position: 'relative', display: 'flex', height: '100%', overflow: 'hidden', color: T.text }, 'data-a2a': 'page', 'data-layout': phone ? 'phone' : beside ? 'wide' : 'medium' },
    h('style', null, CSS),
    h(
      'div',
      { style: { flex: '1 1 0', minWidth: 0, height: '100%', overflow: 'auto' }, inert: cover && phone ? true : undefined },
      h('div', { style: { display: 'flex', flexDirection: 'column', gap: 16, padding: pad, maxWidth: 1400, margin: '0 auto' } }, header, body)
    ),
    selected ? h(DetailPanel, { key: selected.key, ctx, row: selected, now, cover, style: panelStyle, onClose: close }) : null
  )
}

// ── notifications ────────────────────────────────────────────────────────────
const SEEN_KEPT = 200

/** Tells the user, once per call, about a result that cannot be delivered and a question nobody answered.
 *  In the app: a message that stays until it is closed. While they are away: a system notification, which the
 *  system may drop without a word, so the call counts as seen only when that one is clicked or the message in
 *  the app was shown. */
export function watchAttention(ctx) {
  let asking = false
  const check = () => {
    if (asking) return Promise.resolve()
    asking = true
    return getJSON(ctx, '/attention')
      .then(got => {
        // Two lists every window shares: `seen` for good, `sent` to the system but perhaps dropped by it.
        const list = key => (Array.isArray(ctx.storage.get(key, [])) ? ctx.storage.get(key, []) : [])
        const add = key => ctx.storage.set(key, list(key).filter(k => !ids.includes(k)).concat(ids).slice(-SEEN_KEPT))
        const id = item => item.kind + '|' + item.key
        const seen = list('seen')
        const sent = list('sent')
        const here = document.visibilityState === 'visible' && document.hasFocus()
        const fresh = got.items.filter(item => !seen.includes(id(item)) && (here || !sent.includes(id(item))))
        if (!fresh.length) return
        const ids = fresh.map(id)
        const one = fresh.length === 1 ? fresh[0] : null
        const title = !one ? fresh.length + ' A2A calls need you' : one.kind === 'question' ? one.peer + ' asked a question' : 'A result from ' + one.peer + ' was not delivered'
        const text = !one
          ? 'Questions without an answer or results that could not be delivered.'
          : one.kind === 'question'
            ? one.text || 'The call from ' + one.caller + ' waits for an answer.'
            : NEXT[one.delivery] || 'See the A2A page.'
        const reach = one && one.session && one.session_profile ? { label: 'Open chat', go: () => openChat(one) } : { label: 'Show', go: () => host.navigate(ROUTE) }
        if (here) {
          host.notify({ kind: 'warning', title, message: text, action: { label: reach.label, onClick: reach.go } })
          add('seen')
        } else if (ctx.os && ctx.os.notify) {
          add('sent')
          // No `activate`: it navigates after `onActivate` and would leave the chat again.
          ctx.os.notify({ title, body: text, onActivate: () => (add('seen'), reach.go()) })
        }
      })
      .catch(() => {}) // no connection or an older data service: the page itself says so
      .finally(() => (asking = false))
  }
  ctx.setInterval(check, ATTENTION_POLL_MS)
  ctx.setTimeout(check, 5000)
  return check
}

// ── the dot beside the sidebar entry ─────────────────────────────────────────
// The app's sidebar entry takes only an icon and a label, so the dot is a style that follows an attribute of
// the root element. It sits to the right of the label, in the classic sidebar and in the redesigned one. The
// redesigned one hides its labels when folded: there the dot goes on the corner of the icon.
const DOT_ATTR = 'data-a2a-dot'
const DOT_ROW = '.portal-nav-row[aria-label="A2A"]'
const DOT_LABEL = `:is([data-tour="sidebar-nav-${PLUGIN_ID}:nav"], [data-expanded="true"] ${DOT_ROW} .portal-nav-row-label)::after`
const DOT_ICON = `[data-slot="global-nav"]:not([data-expanded="true"]) ${DOT_ROW} .portal-nav-row-icon::after`
const DOT_CSS = `
[${DOT_ATTR}] ${DOT_LABEL}, [${DOT_ATTR}] ${DOT_ICON} { content: ""; display: inline-block; width: 7px; height: 7px; border-radius: 50%; background: var(--a2a-dot); }
[${DOT_ATTR}] ${DOT_LABEL} { margin-left: 6px; vertical-align: middle; }
[${DOT_ATTR}] ${DOT_ICON} { position: absolute; top: -2px; right: -4px; }
[${DOT_ATTR}="running"] { --a2a-dot: var(--ui-red); }
[${DOT_ATTR}="problem"] { --a2a-dot: color-mix(in srgb, var(--ui-yellow) 40%, gold); }
[${DOT_ATTR}="done"] { --a2a-dot: var(--ui-green); }
@media (prefers-reduced-motion: no-preference) {
  :is([${DOT_ATTR}="running"], [${DOT_ATTR}="problem"]) ${DOT_LABEL}, :is([${DOT_ATTR}="running"], [${DOT_ATTR}="problem"]) ${DOT_ICON} { animation: a2a-blink 0.6s ease-in-out infinite alternate; }
}
@keyframes a2a-blink { to { opacity: 0.15; } }
`
// Whether the A2A page is on screen, or was opened since the last poll: what it lists has then been seen.
const look = { open: 0, pending: false }

function isRunning(row, now) {
  if (row.state === 'open') return true
  return ['sent', 'no-reply', 'working', 'submitted'].includes(row.state) && now - row.start_ts < BLOCKING_MAX_S
}

/** "running" while any call runs; else, of the calls that ended since the A2A page was last on screen,
 *  "problem" when one went wrong and "done" when all went well; else null. `ended`: every call that ended,
 *  with how it ended, so a result that turns out undeliverable later is news again. */
export function dotState(rows, now, seen) {
  const settled = rows.filter(r => !isRunning(r, now) && (r.problem || DONE_STATES.has(r.state)))
  const id = r => (r.problem ? 'problem|' : 'done|') + r.key
  const fresh = seen ? settled.filter(r => !seen.includes(id(r))) : []
  const state = rows.some(r => isRunning(r, now)) ? 'running' : fresh.some(r => r.problem) ? 'problem' : fresh.length ? 'done' : null
  return { state, ended: settled.map(id) }
}

export function watchDot(ctx) {
  const root = document.documentElement
  const style = document.createElement('style')
  style.textContent = DOT_CSS
  document.head.appendChild(style)
  let gone = false
  const show = state => {
    if (gone || !state) root.removeAttribute(DOT_ATTR)
    else if (root.getAttribute(DOT_ATTR) !== state) root.setAttribute(DOT_ATTR, state)
  }
  ctx.onDispose(() => {
    gone = true
    style.remove()
    show(null)
  })
  let asking = false
  let held = null
  const check = () => {
    if (asking || document.visibilityState === 'hidden') return Promise.resolve()
    asking = true
    return getJSON(ctx, '/tasks?since=' + DOT_WINDOW + '&limit=' + LIMIT + '&problems=0' + (held ? '&known=' + encodeURIComponent(held.version) : ''))
      .then(got => {
        if (!got.unchanged) held = { version: got.version, rows: got.rows }
        const kept = ctx.storage.get('dotSeen', null)
        const seen = Array.isArray(kept) ? kept : null
        const { state, ended } = dotState(held.rows, got.generated_ts, seen)
        // The first time ever, what already ended is not news.
        if (!seen || look.open || look.pending) {
          look.pending = false
          if (!seen || ended.join() !== seen.join()) ctx.storage.set('dotSeen', ended)
          show(state === 'running' ? state : null)
        } else show(state)
      })
      .catch(() => {
        held = null
        show(null) // what the calls do is not known: no dot
      })
      .finally(() => (asking = false))
  }
  ctx.setInterval(check, DOT_POLL_MS)
  return check
}

export default {
  id: PLUGIN_ID, // must match the package and backend namespace: ctx.rest('/tasks') -> /api/plugins/a2a-monitor/tasks
  name: 'A2A monitor',
  register(ctx) {
    ctx.registerMany([
      { id: 'page', area: ROUTES_AREA, data: { path: ROUTE }, render: () => h(A2AMonitorPage, { ctx }) },
      { id: 'nav', area: SIDEBAR_NAV_AREA, data: { path: ROUTE, label: 'A2A', codicon: 'pulse' } }
    ])
    watchAttention(ctx)
    watchDot(ctx)
  }
}
