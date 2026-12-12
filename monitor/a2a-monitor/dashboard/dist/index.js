/* A2A monitor: Hermes dashboard tab. Plain IIFE, no build step, React and UI components from the
 * plugin SDK. Every text that comes from an audit line or a record (peer-supplied) is rendered as a
 * React text child or attribute, never as HTML. */
(function () {
  "use strict";

  const SDK = window.__HERMES_PLUGIN_SDK__;
  const REGISTRY = window.__HERMES_PLUGINS__;
  if (!SDK || !REGISTRY) return;

  const React = SDK.React;
  const h = React.createElement;
  const useState = SDK.hooks.useState;
  const useEffect = SDK.hooks.useEffect;
  const useMemo = SDK.hooks.useMemo;
  const C = SDK.components;
  const Card = C.Card, CardHeader = C.CardHeader, CardTitle = C.CardTitle, CardContent = C.CardContent;
  const Badge = C.Badge, Button = C.Button, Label = C.Label, Select = C.Select, SelectOption = C.SelectOption;
  const Checkbox = C.Checkbox || function (props) {
    return h("input", {
      type: "checkbox", checked: !!props.checked, id: props.id,
      onChange: function (ev) { if (props.onCheckedChange) props.onCheckedChange(ev.target.checked); },
    });
  };

  const API = "/api/plugins/a2a-monitor";
  const POLL_MS = 2000;
  const LIMIT = 200;
  const OK_STATES = new Set(["completed", "working", "submitted", "open", "replied", "sent"]);
  const LIVE_STATES = new Set(["open", "working", "submitted"]);
  // Not a problem and not a success: the request was sent, its outcome is not on record.
  const UNKNOWN_STATES = new Set(["sent"]);
  const DETAIL_POLL_MS = 5000;
  const WINDOWS = [["1h", "Last hour"], ["24h", "Last 24 hours"], ["7d", "Last 7 days"]];

  // ── formatting ─────────────────────────────────────────────────────────────
  function isProblem(state) { return !OK_STATES.has(state); }

  function fmtDuration(seconds) {
    if (seconds === null || seconds === undefined || !isFinite(seconds)) return "-";
    if (seconds < 60) return seconds.toFixed(1) + "s";
    const s = Math.floor(seconds);
    const pad = function (n) { return String(n).padStart(2, "0"); };
    if (s < 3600) return Math.floor(s / 60) + "m" + pad(s % 60) + "s";
    if (s < 86400) return Math.floor(s / 3600) + "h" + pad(Math.floor(s % 3600 / 60)) + "m";
    return Math.floor(s / 86400) + "d" + pad(Math.floor(s % 86400 / 3600)) + "h";
  }

  function fmtTime(ts, withDate) {
    if (ts === null || ts === undefined) return "-";
    const d = new Date(ts * 1000);
    const time = d.toLocaleTimeString(undefined, { hour: "2-digit", minute: "2-digit", second: "2-digit" });
    const today = new Date().toDateString() === d.toDateString();
    return (withDate || !today) ? d.toLocaleDateString(undefined, { month: "short", day: "numeric" }) + " " + time : time;
  }

  function stateLabel(state) { return UNKNOWN_STATES.has(state) ? "unknown outcome" : state; }

  function stateTone(state) {
    if (isProblem(state)) return "destructive";
    if (UNKNOWN_STATES.has(state)) return "outline";
    if (LIVE_STATES.has(state)) return "warning";
    if (state === "completed" || state === "replied") return "success";
    return "outline";
  }

  function windowLabel(span) {
    const found = WINDOWS.find(function (w) { return w[0] === span; });
    return found ? found[1].toLowerCase() : span;
  }

  // ── data ───────────────────────────────────────────────────────────────────
  /** Polls /tasks every POLL_MS while the document is visible; keeps the last good payload on errors. */
  function useTasks(since, problems) {
    const [state, setState] = useState({ data: null, error: null, receivedAt: 0 });
    useEffect(function () {
      let alive = true, timer = null, inFlight = false;
      function schedule(ms) { clearTimeout(timer); timer = setTimeout(tick, ms); }
      function tick() {
        if (!alive || inFlight || document.hidden) return;  // a hidden tab resumes on visibilitychange
        inFlight = true;
        const url = API + "/tasks?since=" + encodeURIComponent(since) + "&limit=" + LIMIT
          + "&problems=" + (problems ? "1" : "0");
        Promise.resolve().then(function () { return SDK.fetchJSON(url); }).then(function (data) {
          if (!alive) return;
          if (data && data.ok) setState({ data: data, error: null, receivedAt: Date.now() });
          else setState(function (prev) {
            return Object.assign({}, prev, { error: "The A2A monitor API answered with an error ("
              + String((data && data.error) || "unknown") + ")." });
          });
        }, function (err) {
          if (!alive) return;
          setState(function (prev) {
            return Object.assign({}, prev, { error: "The A2A monitor API is unreachable ("
              + String((err && err.message) || err) + ")." });
          });
        }).then(function () {
          inFlight = false;
          if (alive && !document.hidden) schedule(POLL_MS);
        });
      }
      function onVisibility() {
        if (document.hidden) clearTimeout(timer);
        else schedule(0);
      }
      document.addEventListener("visibilitychange", onVisibility);
      tick();
      return function () {
        alive = false;
        clearTimeout(timer);
        document.removeEventListener("visibilitychange", onVisibility);
      };
    }, [since, problems]);
    return state;
  }

  /** The detail of one task, fetched again whenever ``version`` (the row's state) changes and, while
   *  ``live`` (the task is not finished), every DETAIL_POLL_MS while the document is visible. */
  function useTask(key, version, live) {
    const [state, setState] = useState({ key: null, data: null, error: null });
    useEffect(function () {
      if (!key) return undefined;
      let alive = true, inFlight = false, timer = null;
      function fetchOnce() {
        if (inFlight) return;
        inFlight = true;
        Promise.resolve().then(function () {
          return SDK.fetchJSON(API + "/task?key=" + encodeURIComponent(key));
        }).then(function (data) {
          if (alive) setState({ key: key, data: data, error: data && data.ok ? null : String((data && data.error) || "unknown") });
        }, function (err) {
          if (alive) setState({ key: key, data: null, error: String((err && err.message) || err) });
        }).then(function () { inFlight = false; });
      }
      fetchOnce();
      if (live) timer = setInterval(function () { if (alive && !document.hidden) fetchOnce(); }, DETAIL_POLL_MS);
      return function () { alive = false; clearInterval(timer); };
    }, [key, version, live]);
    return state.key === key ? state : { key: key, data: null, error: null };
  }

  /** Seconds on the server's clock, ticking every second while ``active``. */
  function useServerNow(data, receivedAt, active) {
    const [, setTick] = useState(0);
    useEffect(function () {
      if (!active) return undefined;
      const id = setInterval(function () { setTick(function (n) { return n + 1; }); }, 1000);
      return function () { clearInterval(id); };
    }, [active]);
    return data ? data.generated_ts + (Date.now() - receivedAt) / 1000 : Date.now() / 1000;
  }

  // ── pieces ─────────────────────────────────────────────────────────────────
  function Stat(props) {
    return h("div", { className: "a2a-stat" + (props.tone ? " a2a-stat--" + props.tone : "") },
      h("div", { className: "a2a-stat-label" }, props.label),
      h("div", { className: "a2a-stat-value" }, props.value));
  }

  function SummaryStrip(props) {
    const s = props.data.summary;
    return h("div", { className: "a2a-stats" },
      h(Stat, { label: "Calls, " + windowLabel(props.since), value: String(s.matching) }),
      h(Stat, { label: "Problems", value: String(s.problems), tone: s.problems ? "problem" : null }),
      s.unknown ? h(Stat, { label: "Unknown outcome", value: String(s.unknown) }) : null,
      h(Stat, { label: "Open now", value: String(s.open.length), tone: s.open.length ? "live" : null }),
      h(Stat, { label: "Refused files", value: String(props.data.refused_files) }),
      h(Stat, { label: "Median duration", value: fmtDuration(s.median_duration_s) }));
  }

  function StateBadge(props) {
    const row = props.row;
    return h("span", { className: "a2a-state" },
      h(Badge, { tone: stateTone(row.state) }, stateLabel(row.state)),
      row.resumed ? h("span", { className: "a2a-resumed", title: "Resumed after a gateway restart" }, "*") : null);
  }

  // The agent map: one node per agent on a circle, one arrow per caller -> peer edge.
  const MAP_W = 640, MAP_H = 360, NODE_R = 20;

  function layout(agents) {
    const pos = {};
    const n = agents.length;
    const radius = Math.min(MAP_W, MAP_H) / 2 - 56;
    agents.forEach(function (name, i) {
      if (n === 1) { pos[name] = { x: MAP_W / 2, y: MAP_H / 2 }; return; }
      const a = -Math.PI / 2 + 2 * Math.PI * i / n;
      pos[name] = { x: MAP_W / 2 + radius * Math.cos(a), y: MAP_H / 2 + radius * Math.sin(a) };
    });
    return pos;
  }

  function edgeGeometry(a, b, curved) {
    if (a === b) return null;
    const dx = b.x - a.x, dy = b.y - a.y, len = Math.hypot(dx, dy) || 1;
    const ux = dx / len, uy = dy / len;
    const bend = curved ? 28 : 0;
    const qx = (a.x + b.x) / 2 - uy * bend, qy = (a.y + b.y) / 2 + ux * bend;
    function toward(p, tx, ty, d) {
      const vx = tx - p.x, vy = ty - p.y, l = Math.hypot(vx, vy) || 1;
      return { x: p.x + vx / l * d, y: p.y + vy / l * d };
    }
    const s = toward(a, qx, qy, NODE_R + 2), e = toward(b, qx, qy, NODE_R + 6);
    return {
      d: "M" + s.x.toFixed(1) + " " + s.y.toFixed(1) + " Q" + qx.toFixed(1) + " " + qy.toFixed(1)
        + " " + e.x.toFixed(1) + " " + e.y.toFixed(1),
      lx: 0.25 * s.x + 0.5 * qx + 0.25 * e.x, ly: 0.25 * s.y + 0.5 * qy + 0.25 * e.y,
    };
  }

  function AgentMap(props) {
    const agents = props.agents, edges = props.edges;
    const pos = useMemo(function () { return layout(agents); }, [agents.join("\u0000")]);
    if (!agents.length) return h("div", { className: "a2a-empty" }, "No agents have called each other in this window.");
    const pairs = new Set(edges.map(function (e) { return e.caller + "\u0000" + e.peer; }));
    const busy = new Set();
    edges.forEach(function (e) { if (e.open) { busy.add(e.caller); busy.add(e.peer); } });
    const arrow = function (id) {
      return h("marker", { id: "a2a-monitor-arrow-" + id, viewBox: "0 0 10 10", refX: 8, refY: 5,
        markerWidth: 7, markerHeight: 7, orient: "auto-start-reverse" },
        h("path", { d: "M0 0 L10 5 L0 10 z", className: "a2a-arrow a2a-arrow--" + id }));
    };
    return h("svg", { className: "a2a-map", viewBox: "0 0 " + MAP_W + " " + MAP_H, role: "img",
      "aria-label": "Agent map: " + agents.length + " agents, " + edges.length + " caller to peer links" },
      h("defs", null, arrow("idle"), arrow("open"), arrow("problem")),
      edges.map(function (e) {
        const a = pos[e.caller], b = pos[e.peer];
        if (!a || !b) return null;
        const problem = e.last_state !== null && isProblem(e.last_state);
        const kind = e.open ? "open" : problem ? "problem" : "idle";
        const title = e.caller + " → " + e.peer + ": " + e.total + " calls in the window, " + e.open
          + " open now, " + e.problems + " problems" + (e.last_state ? "; last " + e.last_state + " at "
          + fmtTime(e.last_start_ts, true) : "");
        const label = String(e.total) + (e.open ? " · " + e.open + " open" : "")
          + (e.problems ? " · " + e.problems + "!" : "");
        const cls = "a2a-edge" + (e.open ? " a2a-edge--open" : "") + (problem ? " a2a-edge--problem" : "");
        let d, lx, ly;
        if (e.caller === e.peer) {
          d = "M" + (a.x - 10) + " " + (a.y - NODE_R + 2) + " C" + (a.x - 40) + " " + (a.y - 70) + " " + (a.x + 40)
            + " " + (a.y - 70) + " " + (a.x + 10) + " " + (a.y - NODE_R - 4);
          lx = a.x; ly = a.y - 62;
        } else {
          const g = edgeGeometry(a, b, pairs.has(e.peer + "\u0000" + e.caller));
          d = g.d; lx = g.lx; ly = g.ly;
        }
        return h("g", { key: e.caller + "\u0000" + e.peer, className: cls },
          h("title", null, title),
          h("path", { d: d, className: "a2a-edge-line", markerEnd: "url(#a2a-monitor-arrow-" + kind + ")" }),
          h("text", { x: lx, y: ly - 5, textAnchor: "middle", className: "a2a-edge-label" }, label));
      }),
      agents.map(function (name) {
        const p = pos[name];
        const selected = props.selected === name;
        return h("g", { key: name, className: "a2a-node" + (busy.has(name) ? " a2a-node--busy" : "")
            + (selected ? " a2a-node--selected" : ""), transform: "translate(" + p.x + " " + p.y + ")",
          tabIndex: 0, role: "button", "aria-pressed": selected,
          onClick: function () { props.onPick(selected ? "" : name); },
          onKeyDown: function (ev) { if (ev.key === "Enter" || ev.key === " ") { ev.preventDefault(); props.onPick(selected ? "" : name); } } },
          h("title", null, name + (selected ? " (click to clear the filter)" : " (click to show only its calls)")),
          h("circle", { r: NODE_R, className: "a2a-node-dot" }),
          h("text", { y: 4, textAnchor: "middle", className: "a2a-node-initial" }, name.slice(0, 2).toUpperCase()),
          h("text", { y: NODE_R + 16, textAnchor: "middle", className: "a2a-node-label" },
            name.length > 18 ? name.slice(0, 17) + "…" : name));
      }));
  }

  function Filters(props) {
    const f = props.filters, set = props.setFilter;
    function select(id, label, value, onChange, options) {
      return h("div", { className: "a2a-filter" },
        h(Label, { htmlFor: id, className: "a2a-filter-label" }, label),
        h(Select, { id: id, value: value, onValueChange: function (v) { onChange(v == null ? "" : v); } },
          options.map(function (o) { return h(SelectOption, { key: o[0], value: o[0] }, o[1]); })));
    }
    return h("div", { className: "a2a-filters" },
      select("a2a-window", "Window", f.since, function (v) { set("since", v || "24h"); }, WINDOWS),
      select("a2a-agent", "Agent", f.agent, function (v) { set("agent", v); },
        [["", "All agents"]].concat(props.agents.map(function (a) { return [a, a]; }))),
      select("a2a-state", "State", f.state, function (v) { set("state", v); },
        [["", "All states"]].concat(props.states.map(function (s) { return [s, s]; }))),
      h("div", { className: "a2a-filter a2a-filter--check" },
        h(Checkbox, { id: "a2a-problems", checked: f.problems,
          onCheckedChange: function (c) { set("problems", c === true); } }),
        h(Label, { htmlFor: "a2a-problems" }, "Problems only")));
  }

  function TaskTable(props) {
    const rows = props.rows;
    if (!rows.length) return h("div", { className: "a2a-empty" }, props.emptyText);
    return h("div", { className: "a2a-table-wrap" },
      h("table", { className: "a2a-table" },
        h("thead", null, h("tr", null, ["Start", "Caller", "Peer", "Mode", "State", "Duration", "Request"]
          .map(function (c) { return h("th", { key: c, scope: "col" }, c); }))),
        h("tbody", null, rows.map(function (r) {
          const live = r.state === "open";
          const selected = props.selectedKey === r.key;
          const duration = live ? fmtDuration(Math.max(0, props.now - r.start_ts)) : fmtDuration(r.duration_s);
          return h("tr", { key: r.key, tabIndex: 0, "aria-selected": selected,
            className: "a2a-row" + (live ? " a2a-row--open" : "") + (isProblem(r.state) ? " a2a-row--problem" : "")
              + (selected ? " a2a-row--selected" : ""),
            onClick: function () { props.onSelect(selected ? null : r.key); },
            onKeyDown: function (ev) { if (ev.key === "Enter" || ev.key === " ") { ev.preventDefault(); props.onSelect(selected ? null : r.key); } } },
            h("td", { className: "a2a-mono" }, fmtTime(r.start_ts)),
            h("td", null, r.caller),
            h("td", null, r.peer),
            h("td", null, r.mode),
            h("td", null, h(StateBadge, { row: r })),
            h("td", { className: "a2a-mono" + (live ? " a2a-ticking" : "") }, duration),
            h("td", { className: "a2a-request" },
              h("div", { className: "a2a-request-text", title: r.request || "" }, r.request || "-"),
              r.error ? h("div", { className: "a2a-request-error", title: r.error }, r.error) : null));
        }))));
  }

  function Field(props) {
    if (props.value === null || props.value === undefined || props.value === "") return null;
    return h(React.Fragment, null, h("dt", null, props.label), h("dd", { className: props.mono ? "a2a-mono" : null }, props.value));
  }

  function DetailPanel(props) {
    const detail = useTask(props.row.key, props.row.state + "|" + props.row.duration_s + "|" + props.row.notes.length,
      LIVE_STATES.has(props.row.state));
    const row = (detail.data && detail.data.ok && detail.data.row) || props.row;
    const events = (detail.data && detail.data.ok && detail.data.events) || null;
    return h(Card, { className: "a2a-detail" },
      h(CardHeader, { className: "a2a-detail-header" },
        h(CardTitle, { className: "a2a-detail-title" }, row.caller + " → " + row.peer),
        h(Button, { ghost: true, size: "sm", onClick: props.onClose, "aria-label": "Close the detail" }, "Close")),
      h(CardContent, { className: "a2a-detail-body" },
        h("dl", { className: "a2a-fields" },
          h(Field, { label: "State", value: h(StateBadge, { row: row }) }),
          h(Field, { label: "Mode", value: row.mode }),
          h(Field, { label: "Started", value: fmtTime(row.start_ts, true) }),
          h(Field, { label: "Duration", value: row.state === "open" ? "open for " + fmtDuration(props.now - row.start_ts) : fmtDuration(row.duration_s) }),
          h(Field, { label: "Task id", value: row.task_id, mono: true }),
          h(Field, { label: "RPC id", value: row.rpc_id, mono: true }),
          h(Field, { label: "Context", value: row.context_id, mono: true }),
          h(Field, { label: "Message", value: row.message_id, mono: true }),
          h(Field, { label: "Joined by", value: row.link.join(", ") }),
          h(Field, { label: "Request", value: row.request })),
        row.error ? h("div", { className: "a2a-detail-error" }, h("div", { className: "a2a-section-label" }, "Error"),
          h("div", { className: "a2a-pre" }, row.error)) : null,
        row.notes.length ? h("div", null, h("div", { className: "a2a-section-label" }, "Chain notes"),
          h("ul", { className: "a2a-notes" }, row.notes.map(function (n, i) { return h("li", { key: i }, n); }))) : null,
        h("div", { className: "a2a-section-label" }, "Events"),
        detail.error ? h("div", { className: "a2a-error-inline" },
          detail.error === "NotFound" ? "This task is no longer on record." : "The events could not be loaded (" + detail.error + ").")
          : !events ? h("div", { className: "a2a-muted" }, "Loading…")
          : h("ol", { className: "a2a-events" }, events.map(function (ev, i) {
            return h("li", { key: i, className: "a2a-event" },
              h("span", { className: "a2a-mono a2a-event-time" }, fmtTime(ev.ts, true)),
              h("span", { className: "a2a-event-name" }, ev.event),
              h("span", { className: "a2a-muted" }, ev.profile ? ev.side + " " + ev.profile : ev.side || ""),
              ev.state ? h(Badge, { tone: stateTone(ev.state) }, stateLabel(ev.state)) : null,
              ev.text ? h("div", { className: "a2a-event-text" }, ev.text) : null);
          }))));
  }

  // ── page ───────────────────────────────────────────────────────────────────
  function sortRows(rows) {
    const open = rows.filter(function (r) { return r.state === "open"; })
      .sort(function (a, b) { return a.start_ts - b.start_ts; });
    const done = rows.filter(function (r) { return r.state !== "open"; })
      .sort(function (a, b) { return b.start_ts - a.start_ts; });
    return open.concat(done);
  }

  function A2AMonitorPage() {
    const [filters, setFilters] = useState({ since: "24h", agent: "", state: "", problems: false });
    const [selectedKey, setSelectedKey] = useState(null);
    const polled = useTasks(filters.since, filters.problems);
    const data = polled.data;
    function setFilter(name, value) {
      setFilters(function (prev) { const next = Object.assign({}, prev); next[name] = value; return next; });
    }

    const rows = useMemo(function () {
      if (!data) return [];
      return sortRows(data.rows.filter(function (r) {
        return (!filters.agent || r.caller === filters.agent || r.peer === filters.agent)
          && (!filters.state || r.state === filters.state);
      }));
    }, [data, filters.agent, filters.state]);
    const states = useMemo(function () {
      return data ? Array.from(new Set(data.rows.map(function (r) { return r.state; }))).sort() : [];
    }, [data]);
    const hasOpen = rows.some(function (r) { return r.state === "open"; }) || selectedKey !== null;
    const now = useServerNow(data, polled.receivedAt, hasOpen);
    const selectedRow = data && selectedKey ? data.rows.find(function (r) { return r.key === selectedKey; }) : null;

    const header = h("div", { className: "a2a-header" },
      h("div", null,
        h("h2", { className: "a2a-title" }, "A2A calls"),
        h("div", { className: "a2a-muted" }, data
          ? "Profiles: " + data.root + " ·\u00a0" + fmtTime(data.generated_ts)
          : "Calls between the agent profiles of this host")),
      data ? h("span", { className: "a2a-live", title: "Refreshed every 2 seconds while this tab is visible" }, "live") : null);

    if (!data) {
      return h("div", { className: "a2a-page" }, header,
        polled.error
          ? h(Card, null, h(CardContent, { className: "a2a-error" }, polled.error))
          : h(Card, null, h(CardContent, { className: "a2a-empty" }, "Loading…")));
    }

    const empty = !data.rows.length && !data.edges.length;
    return h("div", { className: "a2a-page" }, header,
      polled.error ? h("div", { className: "a2a-error", role: "status" },
        polled.error + " Showing the data of " + fmtTime(data.generated_ts) + ".") : null,
      h(SummaryStrip, { data: data, since: filters.since }),
      empty ? h(Card, null, h(CardContent, { className: "a2a-empty" },
        filters.problems ? "No problems in the " + windowLabel(filters.since) + "."
          : "No A2A calls in the " + windowLabel(filters.since) + ". New calls appear here within two seconds.")) : null,
      empty ? null : h(Card, null,
        h(CardHeader, null, h(CardTitle, { className: "a2a-card-title" }, "Agent map")),
        h(CardContent, null,
          h(AgentMap, { agents: data.agents, edges: data.edges, selected: filters.agent,
            onPick: function (name) { setFilter("agent", name); } }),
          h("div", { className: "a2a-legend" },
            h("span", { className: "a2a-legend-item a2a-legend--open" }, "open task"),
            h("span", { className: "a2a-legend-item a2a-legend--problem" }, "last task a problem"),
            h("span", { className: "a2a-legend-item" }, "label: calls · open · problems")))),
      h("div", { className: "a2a-main" + (selectedRow ? " a2a-main--detail" : "") },
        h(Card, null,
          h(CardHeader, null, h(CardTitle, { className: "a2a-card-title" }, "Tasks")),
          h(CardContent, null,
            h(Filters, { filters: filters, setFilter: setFilter, agents: data.agents, states: states }),
            h(TaskTable, { rows: rows, now: now, selectedKey: selectedKey, onSelect: setSelectedKey,
              emptyText: "No task matches these filters." }))),
        selectedRow ? h(DetailPanel, { row: selectedRow, now: now, onClose: function () { setSelectedKey(null); } }) : null));
  }

  REGISTRY.register("a2a-monitor", A2AMonitorPage);
})();
