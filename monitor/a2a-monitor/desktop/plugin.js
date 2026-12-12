/* A2A monitor: Hermes Desktop page. Plain ESM, no build step, loaded uncompiled by the app.
 *
 * The desktop half of the a2a-monitor package: the app copies this file into
 * $HERMES_HOME/desktop-plugins/a2a-monitor/ and ctx.rest('/tasks') reaches the package's
 * dashboard/plugin_api.py at /api/plugins/a2a-monitor/tasks. It shows the same four parts as the
 * dashboard tab (summary, agent map, live table with filters, detail) and only ever calls the two
 * read-only GET routes. Every text that comes from an audit line or a record (peer-supplied) is
 * rendered as a React text child or attribute, never as HTML.
 *
 * React itself comes from `react`, one of the three specifiers the loader resolves (the SDK does not
 * re-export createElement or the hooks). */
// prettier-ignore
import { Badge, Button, Checkbox, EmptyState, ErrorState, ROUTES_AREA, SIDEBAR_NAV_AREA, SegmentedControl, Select, SelectContent, SelectItem, SelectTrigger, SelectValue, StatusDot, useQuery } from '@hermes/plugin-sdk'
import { Fragment, createElement as h, useEffect, useMemo, useState } from 'react'

const PLUGIN_ID = 'a2a-monitor'
const ROUTE = '/a2a'
const POLL_MS = 2000
const LIMIT = 200
const ALL = '__all__' // Radix Select refuses an empty-string item value
const OK_STATES = new Set(['completed', 'working', 'submitted', 'open', 'replied', 'sent'])
const LIVE_STATES = new Set(['open', 'working', 'submitted'])
// Not a problem and not a success: the request was sent, its outcome is not on record.
const UNKNOWN_STATES = new Set(['sent'])
const DETAIL_POLL_MS = 5000
const WINDOWS = [
  ['1h', 'Last hour'],
  ['24h', 'Last 24 hours'],
  ['7d', 'Last 7 days']
]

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
  mono: 'var(--font-mono, ui-monospace, monospace)'
}
const S = {
  page: { height: '100%', overflow: 'auto', color: T.text },
  inner: { display: 'flex', flexDirection: 'column', gap: 16, padding: 20, maxWidth: 1400, margin: '0 auto' },
  card: { border: '1px solid ' + T.stroke, borderRadius: 8, padding: 14, minWidth: 0 },
  cardTitle: { fontSize: 13, fontWeight: 600, marginBottom: 10 },
  muted: { color: T.muted, fontSize: 12 },
  mono: { fontFamily: T.mono, fontVariantNumeric: 'tabular-nums' },
  sectionLabel: { color: T.faint, fontSize: 11, textTransform: 'uppercase', letterSpacing: 0.4, margin: '12px 0 4px' },
  banner: { border: '1px solid ' + T.problem, color: T.problem, borderRadius: 8, padding: '8px 12px', fontSize: 12 }
}

// ── formatting ───────────────────────────────────────────────────────────────
function isProblem(state) {
  return !OK_STATES.has(state)
}

function fmtDuration(seconds) {
  if (seconds === null || seconds === undefined || !isFinite(seconds)) return '-'
  if (seconds < 60) return seconds.toFixed(1) + 's'
  const s = Math.floor(seconds)
  const pad = n => String(n).padStart(2, '0')
  if (s < 3600) return Math.floor(s / 60) + 'm' + pad(s % 60) + 's'
  if (s < 86400) return Math.floor(s / 3600) + 'h' + pad(Math.floor((s % 3600) / 60)) + 'm'
  return Math.floor(s / 86400) + 'd' + pad(Math.floor((s % 86400) / 3600)) + 'h'
}

function fmtTime(ts, withDate) {
  if (ts === null || ts === undefined) return '-'
  const d = new Date(ts * 1000)
  const time = d.toLocaleTimeString(undefined, { hour: '2-digit', minute: '2-digit', second: '2-digit' })
  const today = new Date().toDateString() === d.toDateString()
  return withDate || !today ? d.toLocaleDateString(undefined, { month: 'short', day: 'numeric' }) + ' ' + time : time
}

function stateLabel(state) {
  return UNKNOWN_STATES.has(state) ? 'unknown outcome' : state
}

function stateVariant(state) {
  if (isProblem(state)) return 'destructive'
  if (UNKNOWN_STATES.has(state)) return 'outline'
  if (LIVE_STATES.has(state)) return 'warn'
  if (state === 'completed' || state === 'replied') return 'success'
  return 'outline'
}

function windowLabel(span) {
  const found = WINDOWS.find(w => w[0] === span)
  return found ? found[1].toLowerCase() : span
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

/** Polls /tasks every POLL_MS through the app's React Query client. React Query skips an interval
 *  tick while the document is hidden (refetchIntervalInBackground false), stops when the page
 *  unmounts, returns the in-flight promise instead of starting a second request, and keeps the last
 *  good payload in `data` when a later poll fails. */
function useTasks(ctx, since, problems) {
  return useQuery({
    queryKey: [PLUGIN_ID, 'tasks', since, problems],
    queryFn: () =>
      getJSON(ctx, '/tasks?since=' + encodeURIComponent(since) + '&limit=' + LIMIT + '&problems=' + (problems ? '1' : '0')),
    refetchInterval: POLL_MS,
    refetchIntervalInBackground: false,
    retry: false,
    staleTime: 0,
    placeholderData: previous => previous
  })
}

/** The detail of one task, fetched again whenever `version` (the row's state) changes and, while
 *  `live` (the task is not finished), every DETAIL_POLL_MS so its new lines appear. A NotFound
 *  answer is data here, not an error: the panel says the task is no longer on record. */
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
    retry: false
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

// ── pieces ───────────────────────────────────────────────────────────────────
function Card(props) {
  return h(
    'section',
    { style: Object.assign({}, S.card, props.style), 'data-a2a': props.name },
    props.title ? h('div', { style: S.cardTitle }, props.title) : null,
    props.children
  )
}

function Stat(props) {
  const color = props.tone === 'problem' ? T.problem : props.tone === 'live' ? T.live : T.text
  return h(
    'div',
    { style: { border: '1px solid ' + T.stroke, borderRadius: 8, padding: '10px 12px', minWidth: 130, flex: '1 1 130px' } },
    h('div', { style: { color: T.faint, fontSize: 11 } }, props.label),
    h('div', { style: Object.assign({ fontSize: 20, fontWeight: 600, color: color }, S.mono) }, props.value)
  )
}

function SummaryStrip(props) {
  const s = props.data.summary
  return h(
    'div',
    { style: { display: 'flex', flexWrap: 'wrap', gap: 10 }, 'data-a2a': 'summary' },
    h(Stat, { label: 'Calls, ' + windowLabel(props.since), value: String(s.matching) }),
    h(Stat, { label: 'Problems', value: String(s.problems), tone: s.problems ? 'problem' : null }),
    s.unknown ? h(Stat, { label: 'Unknown outcome', value: String(s.unknown) }) : null,
    h(Stat, { label: 'Open now', value: String(s.open.length), tone: s.open.length ? 'live' : null }),
    h(Stat, { label: 'Refused files', value: String(props.data.refused_files) }),
    h(Stat, { label: 'Median duration', value: fmtDuration(s.median_duration_s) })
  )
}

function StateBadge(props) {
  const row = props.row
  return h(
    'span',
    { style: { display: 'inline-flex', alignItems: 'center', gap: 4 } },
    h(Badge, { variant: stateVariant(row.state) }, stateLabel(row.state)),
    row.resumed ? h('span', { title: 'Resumed after a gateway restart', style: { color: T.faint } }, '*') : null
  )
}

// The agent map: one node per agent on a circle, one arrow per caller -> peer edge.
const MAP_W = 640
const MAP_H = 360
const NODE_R = 20
const EDGE_COLOR = { idle: T.faint, open: T.live, problem: T.problem }

function layout(agents) {
  const pos = {}
  const n = agents.length
  const radius = Math.min(MAP_W, MAP_H) / 2 - 56
  agents.forEach((name, i) => {
    if (n === 1) {
      pos[name] = { x: MAP_W / 2, y: MAP_H / 2 }
      return
    }
    const a = -Math.PI / 2 + (2 * Math.PI * i) / n
    pos[name] = { x: MAP_W / 2 + radius * Math.cos(a), y: MAP_H / 2 + radius * Math.sin(a) }
  })
  return pos
}

function edgeGeometry(a, b, curved) {
  const dx = b.x - a.x
  const dy = b.y - a.y
  const len = Math.hypot(dx, dy) || 1
  const ux = dx / len
  const uy = dy / len
  const bend = curved ? 28 : 0
  const qx = (a.x + b.x) / 2 - uy * bend
  const qy = (a.y + b.y) / 2 + ux * bend
  function toward(p, tx, ty, d) {
    const vx = tx - p.x
    const vy = ty - p.y
    const l = Math.hypot(vx, vy) || 1
    return { x: p.x + (vx / l) * d, y: p.y + (vy / l) * d }
  }
  const s = toward(a, qx, qy, NODE_R + 2)
  const e = toward(b, qx, qy, NODE_R + 6)
  return {
    d: 'M' + s.x.toFixed(1) + ' ' + s.y.toFixed(1) + ' Q' + qx.toFixed(1) + ' ' + qy.toFixed(1) + ' ' + e.x.toFixed(1) + ' ' + e.y.toFixed(1),
    lx: 0.25 * s.x + 0.5 * qx + 0.25 * e.x,
    ly: 0.25 * s.y + 0.5 * qy + 0.25 * e.y
  }
}

function AgentMap(props) {
  const agents = props.agents
  const edges = props.edges
  const pos = useMemo(() => layout(agents), [agents.join('\u0000')])
  if (!agents.length) return h('div', { style: S.muted }, 'No agents have called each other in this window.')
  const pairs = new Set(edges.map(e => e.caller + '\u0000' + e.peer))
  const busy = new Set()
  edges.forEach(e => {
    if (e.open) {
      busy.add(e.caller)
      busy.add(e.peer)
    }
  })
  const marker = kind =>
    h(
      'marker',
      {
        key: kind,
        id: 'a2a-monitor-desktop-arrow-' + kind,
        viewBox: '0 0 10 10',
        refX: 8,
        refY: 5,
        markerWidth: 7,
        markerHeight: 7,
        orient: 'auto-start-reverse'
      },
      h('path', { d: 'M0 0 L10 5 L0 10 z', style: { fill: EDGE_COLOR[kind] } })
    )
  return h(
    'svg',
    {
      viewBox: '0 0 ' + MAP_W + ' ' + MAP_H,
      role: 'img',
      style: { width: '100%', maxHeight: 380, display: 'block' },
      'aria-label': 'Agent map: ' + agents.length + ' agents, ' + edges.length + ' caller to peer links'
    },
    h('defs', null, marker('idle'), marker('open'), marker('problem')),
    edges.map(e => {
      const a = pos[e.caller]
      const b = pos[e.peer]
      if (!a || !b) return null
      const problem = e.last_state !== null && isProblem(e.last_state)
      const kind = e.open ? 'open' : problem ? 'problem' : 'idle'
      const title =
        e.caller + ' → ' + e.peer + ': ' + e.total + ' calls in the window, ' + e.open + ' open now, ' + e.problems + ' problems' +
        (e.last_state ? '; last ' + e.last_state + ' at ' + fmtTime(e.last_start_ts, true) : '')
      const label = String(e.total) + (e.open ? ' · ' + e.open + ' open' : '') + (e.problems ? ' · ' + e.problems + '!' : '')
      let d, lx, ly
      if (e.caller === e.peer) {
        d = 'M' + (a.x - 10) + ' ' + (a.y - NODE_R + 2) + ' C' + (a.x - 40) + ' ' + (a.y - 70) + ' ' + (a.x + 40) + ' ' + (a.y - 70) + ' ' + (a.x + 10) + ' ' + (a.y - NODE_R - 4)
        lx = a.x
        ly = a.y - 62
      } else {
        const g = edgeGeometry(a, b, pairs.has(e.peer + '\u0000' + e.caller))
        d = g.d
        lx = g.lx
        ly = g.ly
      }
      return h(
        'g',
        { key: e.caller + '\u0000' + e.peer, 'data-edge-kind': kind },
        h('title', null, title),
        h(
          'path',
          {
            d: d,
            fill: 'none',
            strokeWidth: e.open ? 2.2 : 1.6,
            strokeDasharray: e.open ? '6 5' : undefined,
            markerEnd: 'url(#a2a-monitor-desktop-arrow-' + kind + ')',
            style: { stroke: EDGE_COLOR[kind] }
          },
          e.open ? h('animate', { attributeName: 'stroke-dashoffset', from: '22', to: '0', dur: '0.9s', repeatCount: 'indefinite' }) : null
        ),
        h('text', { x: lx, y: ly - 5, textAnchor: 'middle', style: { fill: T.muted, fontSize: 11 } }, label)
      )
    }),
    agents.map(name => {
      const p = pos[name]
      const selected = props.selected === name
      const pick = () => props.onPick(selected ? '' : name)
      return h(
        'g',
        {
          key: name,
          'data-agent': name,
          transform: 'translate(' + p.x + ' ' + p.y + ')',
          tabIndex: 0,
          role: 'button',
          'aria-pressed': selected,
          style: { cursor: 'pointer', outline: 'none' },
          onClick: pick,
          onKeyDown: ev => {
            if (ev.key === 'Enter' || ev.key === ' ') {
              ev.preventDefault()
              pick()
            }
          }
        },
        h('title', null, name + (selected ? ' (click to clear the filter)' : ' (click to show only its calls)')),
        busy.has(name)
          ? h(
              'circle',
              { r: NODE_R + 4, fill: 'none', strokeWidth: 2, style: { stroke: T.live } },
              h('animate', { attributeName: 'stroke-opacity', values: '1;0.2;1', dur: '1.6s', repeatCount: 'indefinite' })
            )
          : null,
        h('circle', {
          r: NODE_R,
          strokeWidth: selected ? 2.5 : 1.5,
          style: { fill: selected ? T.selected : 'transparent', stroke: selected ? T.accent : T.stroke }
        }),
        h('text', { y: 4, textAnchor: 'middle', style: { fill: T.text, fontSize: 11, fontWeight: 600 } }, name.slice(0, 2).toUpperCase()),
        h(
          'text',
          { y: NODE_R + 16, textAnchor: 'middle', style: { fill: T.muted, fontSize: 11 } },
          name.length > 18 ? name.slice(0, 17) + '…' : name
        )
      )
    })
  )
}

function Legend() {
  const item = (color, text, dashed) =>
    h(
      'span',
      { style: { display: 'inline-flex', alignItems: 'center', gap: 6 } },
      h('span', { style: { width: 18, borderTop: '2px ' + (dashed ? 'dashed ' : 'solid ') + color } }),
      text
    )
  return h(
    'div',
    { style: Object.assign({ display: 'flex', flexWrap: 'wrap', gap: 16, marginTop: 6 }, S.muted) },
    item(T.live, 'open task', true),
    item(T.problem, 'last task a problem'),
    h('span', null, 'label: calls · open · problems')
  )
}

function FilterSelect(props) {
  return h(
    'span',
    { style: { display: 'inline-flex', alignItems: 'center', gap: 6, fontSize: 12, color: T.muted } },
    props.label,
    h(
      Select,
      { value: props.value || ALL, onValueChange: v => props.onChange(v === ALL || v == null ? '' : v) },
      h(SelectTrigger, { 'aria-label': props.label, style: { minWidth: 140 } }, h(SelectValue, null)),
      h(
        SelectContent,
        null,
        props.options.map(o => h(SelectItem, { key: o[0] || ALL, value: o[0] || ALL }, o[1]))
      )
    )
  )
}

function Filters(props) {
  const f = props.filters
  const set = props.setFilter
  return h(
    'div',
    { style: { display: 'flex', flexWrap: 'wrap', alignItems: 'center', gap: 14, marginBottom: 12 } },
    h(SegmentedControl, {
      options: WINDOWS.map(w => ({ id: w[0], label: w[0] })),
      value: f.since,
      onChange: v => set('since', v || '24h')
    }),
    h(FilterSelect, {
      label: 'Agent',
      value: f.agent,
      onChange: v => set('agent', v),
      options: [['', 'All agents']].concat(props.agents.map(a => [a, a]))
    }),
    h(FilterSelect, {
      label: 'State',
      value: f.state,
      onChange: v => set('state', v),
      options: [['', 'All states']].concat(props.states.map(s => [s, s]))
    }),
    h(
      'span',
      { style: { display: 'inline-flex', alignItems: 'center', gap: 6, fontSize: 12, color: T.muted } },
      h(Checkbox, { id: 'a2a-monitor-problems', checked: f.problems, onCheckedChange: c => set('problems', c === true) }),
      h('label', { htmlFor: 'a2a-monitor-problems' }, 'Problems only')
    )
  )
}

const TH = { textAlign: 'left', fontWeight: 500, color: T.faint, fontSize: 11, padding: '6px 8px', borderBottom: '1px solid ' + T.stroke, whiteSpace: 'nowrap' }
const TD = { padding: '6px 8px', borderBottom: '1px solid ' + T.strokeFaint, verticalAlign: 'top', fontSize: 12 }
const CLAMP = { overflow: 'hidden', textOverflow: 'ellipsis', whiteSpace: 'nowrap', maxWidth: 420 }

function TaskTable(props) {
  const rows = props.rows
  if (!rows.length) return h(EmptyState, { title: props.emptyText })
  return h(
    'div',
    { style: { overflowX: 'auto' } },
    h(
      'table',
      { style: { width: '100%', borderCollapse: 'collapse' }, 'data-a2a': 'table' },
      h('thead', null, h('tr', null, ['Start', 'Caller', 'Peer', 'Mode', 'State', 'Duration', 'Request'].map(c => h('th', { key: c, scope: 'col', style: TH }, c)))),
      h(
        'tbody',
        null,
        rows.map(r => {
          const live = r.state === 'open'
          const problem = isProblem(r.state)
          const selected = props.selectedKey === r.key
          const toggle = () => props.onSelect(selected ? null : r.key)
          return h(
            'tr',
            {
              key: r.key,
              tabIndex: 0,
              'aria-selected': selected,
              'data-key': r.key,
              'data-state': r.state,
              'data-problem': problem ? 'true' : undefined,
              style: {
                cursor: 'pointer',
                background: selected ? T.selected : undefined,
                boxShadow: problem ? 'inset 3px 0 0 ' + T.problem : live ? 'inset 3px 0 0 ' + T.live : undefined
              },
              onClick: toggle,
              onKeyDown: ev => {
                if (ev.key === 'Enter' || ev.key === ' ') {
                  ev.preventDefault()
                  toggle()
                }
              }
            },
            h('td', { style: Object.assign({}, TD, S.mono, { whiteSpace: 'nowrap' }) }, fmtTime(r.start_ts)),
            h('td', { style: TD }, r.caller),
            h('td', { style: TD }, r.peer),
            h('td', { style: TD }, r.mode),
            h(
              'td',
              { style: Object.assign({}, TD, { whiteSpace: 'nowrap' }) },
              problem ? h(StatusDot, { tone: 'bad', title: 'Problem', style: { marginRight: 6 } }) : null,
              h(StateBadge, { row: r })
            ),
            h(
              'td',
              { style: Object.assign({}, TD, S.mono, { whiteSpace: 'nowrap', color: live ? T.live : undefined }) },
              live ? fmtDuration(Math.max(0, props.now - r.start_ts)) : fmtDuration(r.duration_s)
            ),
            h(
              'td',
              { style: TD },
              h('div', { style: CLAMP, title: r.request || '', 'data-a2a': 'request' }, r.request || '-'),
              r.error ? h('div', { style: Object.assign({}, CLAMP, { color: T.problem }), title: r.error }, r.error) : null
            )
          )
        })
      )
    )
  )
}

function Field(props) {
  if (props.value === null || props.value === undefined || props.value === '') return null
  return h(
    Fragment,
    null,
    h('dt', { style: { color: T.faint } }, props.label),
    h('dd', { style: Object.assign({ margin: 0, minWidth: 0, overflowWrap: 'anywhere' }, props.mono ? S.mono : null) }, props.value)
  )
}

function DetailPanel(props) {
  const q = useTask(
    props.ctx,
    props.row.key,
    props.row.state + '|' + props.row.duration_s + '|' + props.row.notes.length,
    LIVE_STATES.has(props.row.state)
  )
  const found = q.data && q.data.ok ? q.data : null
  const row = (found && found.row) || props.row
  const events = found ? found.events : null
  let eventsBody
  if (q.data && !q.data.ok) eventsBody = h('div', { style: S.muted }, 'This task is no longer on record.')
  else if (q.error) eventsBody = h('div', { style: { color: T.problem, fontSize: 12 } }, 'The events could not be loaded (' + String(q.error.message || q.error) + ').')
  else if (!events) eventsBody = h('div', { style: S.muted }, 'Loading…')
  else
    eventsBody = h(
      'ol',
      { style: { listStyle: 'none', margin: 0, padding: 0, display: 'flex', flexDirection: 'column', gap: 8 }, 'data-a2a': 'events' },
      events.map((ev, i) =>
        h(
          'li',
          { key: i, style: { borderLeft: '2px solid ' + T.stroke, paddingLeft: 8, fontSize: 12 } },
          h(
            'div',
            { style: { display: 'flex', flexWrap: 'wrap', alignItems: 'center', gap: 8 } },
            h('span', { style: Object.assign({ color: T.faint }, S.mono) }, fmtTime(ev.ts, true)),
            h('span', { style: { fontWeight: 600 } }, ev.event),
            h('span', { style: { color: T.muted } }, ev.profile ? ev.side + ' ' + ev.profile : ev.side || ''),
            ev.state ? h(Badge, { variant: stateVariant(ev.state) }, stateLabel(ev.state)) : null
          ),
          ev.text ? h('div', { style: { color: T.muted, whiteSpace: 'pre-wrap', overflowWrap: 'anywhere', marginTop: 2 } }, ev.text) : null
        )
      )
    )
  return h(
    Card,
    { name: 'detail', style: { flex: '1 1 340px', maxWidth: 560 } },
    h(
      'div',
      { style: { display: 'flex', alignItems: 'center', justifyContent: 'space-between', gap: 8, marginBottom: 8 } },
      h('div', { style: { fontSize: 13, fontWeight: 600, overflowWrap: 'anywhere' } }, row.caller + ' → ' + row.peer),
      h(Button, { variant: 'ghost', size: 'sm', onClick: props.onClose, 'aria-label': 'Close the detail' }, 'Close')
    ),
    h(
      'dl',
      { style: { display: 'grid', gridTemplateColumns: 'max-content minmax(0, 1fr)', gap: '4px 12px', margin: 0, fontSize: 12 } },
      h(Field, { label: 'State', value: h(StateBadge, { row: row }) }),
      h(Field, { label: 'Mode', value: row.mode }),
      h(Field, { label: 'Started', value: fmtTime(row.start_ts, true) }),
      h(Field, {
        label: 'Duration',
        value: row.state === 'open' ? 'open for ' + fmtDuration(props.now - row.start_ts) : fmtDuration(row.duration_s)
      }),
      h(Field, { label: 'Task id', value: row.task_id, mono: true }),
      h(Field, { label: 'RPC id', value: row.rpc_id, mono: true }),
      h(Field, { label: 'Context', value: row.context_id, mono: true }),
      h(Field, { label: 'Message', value: row.message_id, mono: true }),
      h(Field, { label: 'Joined by', value: row.link.join(', ') }),
      h(Field, { label: 'Request', value: row.request })
    ),
    row.error
      ? h(
          'div',
          null,
          h('div', { style: S.sectionLabel }, 'Error'),
          h('div', { style: { color: T.problem, fontSize: 12, whiteSpace: 'pre-wrap', overflowWrap: 'anywhere' } }, row.error)
        )
      : null,
    row.notes.length
      ? h(
          'div',
          null,
          h('div', { style: S.sectionLabel }, 'Chain notes'),
          h('ul', { style: { margin: 0, paddingLeft: 18, fontSize: 12 } }, row.notes.map((n, i) => h('li', { key: i }, n)))
        )
      : null,
    h('div', { style: S.sectionLabel }, 'Events'),
    eventsBody
  )
}

// ── page ─────────────────────────────────────────────────────────────────────
function sortRows(rows) {
  const open = rows.filter(r => r.state === 'open').sort((a, b) => a.start_ts - b.start_ts)
  const done = rows.filter(r => r.state !== 'open').sort((a, b) => b.start_ts - a.start_ts)
  return open.concat(done)
}

export function A2AMonitorPage(props) {
  const ctx = props.ctx
  const [filters, setFilters] = useState({ since: '24h', agent: '', state: '', problems: false })
  const [selectedKey, setSelectedKey] = useState(null)
  const polled = useTasks(ctx, filters.since, filters.problems)
  const data = polled.data
  const setFilter = (name, value) => setFilters(prev => Object.assign({}, prev, { [name]: value }))

  const rows = useMemo(() => {
    if (!data) return []
    return sortRows(
      data.rows.filter(
        r => (!filters.agent || r.caller === filters.agent || r.peer === filters.agent) && (!filters.state || r.state === filters.state)
      )
    )
  }, [data, filters.agent, filters.state])
  const states = useMemo(() => (data ? Array.from(new Set(data.rows.map(r => r.state))).sort() : []), [data])
  const hasOpen = rows.some(r => r.state === 'open') || selectedKey !== null
  const now = useServerNow(data, polled.dataUpdatedAt || Date.now(), hasOpen)
  const selectedRow = data && selectedKey ? data.rows.find(r => r.key === selectedKey) : null
  const error = errorText(polled.error)

  const header = h(
    'div',
    { style: { display: 'flex', alignItems: 'flex-start', justifyContent: 'space-between', gap: 12 } },
    h(
      'div',
      null,
      h('h2', { style: { fontSize: 18, fontWeight: 600, margin: 0 } }, 'A2A calls'),
      h(
        'div',
        { style: S.muted },
        data ? 'Profiles: ' + data.root + ' ·\u00a0' + fmtTime(data.generated_ts) : 'Calls between the agent profiles of this host'
      )
    ),
    data
      ? h(
          'span',
          {
            style: Object.assign({ display: 'inline-flex', alignItems: 'center', gap: 6 }, S.muted),
            title: 'Refreshed every 2 seconds while this page is visible'
          },
          h(StatusDot, { tone: error ? 'warn' : 'good' }),
          error ? 'stale' : 'live'
        )
      : null
  )

  if (!data) {
    return h(
      'div',
      { style: S.page, 'data-a2a': 'page' },
      h(
        'div',
        { style: S.inner },
        header,
        error
          ? h(ErrorState, {
              title: 'A2A monitor unreachable',
              description: error + ' Check that the a2a-monitor plugin is enabled for this agent.'
            })
          : h(EmptyState, { title: 'Loading…' })
      )
    )
  }

  const empty = !data.rows.length && !data.edges.length
  return h(
    'div',
    { style: S.page, 'data-a2a': 'page' },
    h(
      'div',
      { style: S.inner },
      header,
      error ? h('div', { style: S.banner, role: 'status' }, error + ' Showing the data of ' + fmtTime(data.generated_ts) + '.') : null,
      h(SummaryStrip, { data: data, since: filters.since }),
      empty
        ? h(EmptyState, {
            title: filters.problems ? 'No problems in the ' + windowLabel(filters.since) : 'No A2A calls in the ' + windowLabel(filters.since),
            description: filters.problems ? null : 'New calls appear here within two seconds.'
          })
        : h(Card, { name: 'map', title: 'Agent map' }, h(AgentMap, { agents: data.agents, edges: data.edges, selected: filters.agent, onPick: name => setFilter('agent', name) }), h(Legend, null)),
      h(
        'div',
        { style: { display: 'flex', flexWrap: 'wrap', alignItems: 'flex-start', gap: 16 } },
        h(
          Card,
          { name: 'tasks', title: 'Tasks', style: { flex: '3 1 560px' } },
          h(Filters, { filters: filters, setFilter: setFilter, agents: data.agents, states: states }),
          h(TaskTable, { rows: rows, now: now, selectedKey: selectedKey, onSelect: setSelectedKey, emptyText: 'No task matches these filters.' })
        ),
        selectedRow ? h(DetailPanel, { ctx: ctx, row: selectedRow, now: now, onClose: () => setSelectedKey(null) }) : null
      )
    )
  )
}

export default {
  id: PLUGIN_ID, // must match the package and backend namespace: ctx.rest('/tasks') -> /api/plugins/a2a-monitor/tasks
  name: 'A2A monitor',
  register(ctx) {
    ctx.registerMany([
      { id: 'page', area: ROUTES_AREA, data: { path: ROUTE }, render: () => h(A2AMonitorPage, { ctx: ctx }) },
      { id: 'nav', area: SIDEBAR_NAV_AREA, data: { path: ROUTE, label: 'A2A', codicon: 'pulse' } }
    ])
  }
}
