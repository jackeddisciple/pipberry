import { Detail } from "./detail.ts";
import { el, mark, seconds, upper } from "./dom.ts";
import { nearest } from "./graph.ts";
import { List } from "./list.ts";
import { type Filter, VIOLATION } from "./rows.ts";
import { type Model, shared } from "./run.ts";
import { limits, type Scale } from "./scale.ts";
import { Timeline } from "./timeline.ts";
import { look, type Pick, rowOf, type View, visible } from "./view.ts";

const KEYS: [keys: string, what: string][] = [
  ["↑ ↓", "the entry before or after"],
  ["←", "what led to it"],
  ["→", "what it led to"],
  ["v", "the violation"],
  ["n p", "the next or previous difference between two runs"],
  ["c", "only the chain of this entry, or all"],
  ["r", "routine entries, off or on"],
  ["t", "an even scale, or one by time"],
  ["+ − 0", "closer, wider, all of it"],
  ["/", "search"],
];

/** Room for an entry of a long run, or for all of the time. */
const start = (by: Scale["by"]): Scale => ({ by, zoom: by === "row" ? 14 : 0 });

/** Puts the page together, and holds what is chosen and what shows. */
export function inspector(main: HTMLElement, m: Model, all: boolean): void {
  const off = { classes: new Set<number>(), lanes: new Set<string>() };
  const filter: Omit<Filter, "keep"> = { routine: all, ...off, find: "" };
  const open = new Set<number>();
  let scale = start("row");
  let chosen: Pick | undefined;
  let view: View;

  const violations = m.runs.flatMap((r, side) => [...r.class].flatMap((c, i): Pick[] => (c === VIOLATION ? [{ side, i }] : [])));
  const timeline: Timeline = new Timeline({
    choose,
    lane(name, others) {
      const names = new Set(m.runs.flatMap((r) => r.lanes));
      if (others) {
        const alone = off.lanes.size === names.size - 1 && !off.lanes.has(name);
        off.lanes.clear();
        if (!alone) for (const n of names) if (n !== name) off.lanes.add(n);
      } else if (!off.lanes.delete(name)) off.lanes.add(name);
      update();
    },
    zoom,
  });
  const list = new List({
    choose,
    open(row) {
      open.add(row);
      update();
    },
  });
  const detail = new Detail({ choose, step, only, routine: toggleRoutine });

  const button = (label: string, title: string, does: () => void, ...inside: Node[]) => {
    const b = el("button", { type: "button", className: "pill", title }, ...inside, label);
    b.addEventListener("click", does);
    return b;
  };
  const classes = m.classes.flatMap(([id, name], c) => {
    if (c === VIOLATION) return [];
    const count = el("span", { className: "count" });
    const chip = button(upper(name), `Switch ${name} off or on`, () => {
      if (!off.classes.delete(c)) off.classes.add(c);
      update();
    });
    chip.prepend(mark(id));
    chip.append(count);
    return [{ c, chip, count }];
  });
  const routine = button("Routine", "Reads of the store, messages and machine steps (r)", () => toggleRoutine());
  const find = el("input", { type: "search", placeholder: "Search", aria: { label: "Search entries" } });
  const byRow = button("Even", "An entry a step (t)", () => rescale("row"));
  const byTime = button("Time", "Where their times put them (t)", () => rescale("time"));
  const help = el("dialog", { aria: { label: "Keys" } }, el("h2", {}, "Keys"), el("dl", {}, ...KEYS.map(([k, what]) => el("div", {}, el("dt", {}, k), el("dd", {}, what)))));
  help.addEventListener("click", () => help.close());
  const found = el("output", { className: "quiet" });
  const two = m.runs.length > 1;
  const jump = violations.length ? [button("Violation", "Go to the violation (v)", violation, mark("violation"))] : [];
  if (jump[0]) jump[0].classList.add("violation");
  if (two) jump.push(button("Next difference", "Go to where they part next (n)", () => difference(1)));
  const wider = button("−", "Wider (−)", () => zoom(1 / 1.5));
  const closer = button("+", "Closer (+)", () => zoom(1.5));
  const whole = button("Fit", "All of it (0)", () => zoom(0));
  const bar = el(
    "div",
    { className: "bar", aria: { role: "group", label: "What shows" } },
    ...jump,
    ...classes.map((x) => x.chip),
    routine,
    find,
    found,
    el("span", { className: "group" }, byRow, byTime),
    el("span", { className: "group" }, wider, closer, whole),
    button("?", "Keys (?)", () => help.showModal()),
  );
  const top = el("div", { className: "top" }, bar, timeline.root);
  // The last time is the longest.
  main.style.setProperty("--at", `${Math.max(...m.runs.map((r) => seconds(r.at.at(-1) ?? 0).length))}ch`);
  const heads = two ? [el("div", { className: "heads" }, ...m.runs.map((r) => el("div", {}, r.name)))] : [];
  main.append(top, el("div", { className: "body" }, el("div", { className: two ? "entries two" : "entries" }, ...heads, list.root), detail.root), help);
  new ResizeObserver(() => main.style.setProperty("--top", `${top.offsetHeight}px`)).observe(top);

  find.addEventListener("input", search);
  document.addEventListener("keydown", key);
  addEventListener("hashchange", () => fromHash());
  fromHash() || (violations[0] && choose(violations[0], false));
  if (!chosen) update();

  function update(): void {
    view = look(m, filter as Filter, chosen, open);
    timeline.lanes(view, off.lanes); // First, for the names take of the width.
    scale = fitted(scale.zoom);
    timeline.render(view, scale);
    list.render(view);
    detail.render(view, Boolean(filter.only));
    routine.setAttribute("aria-pressed", String(filter.routine));
    byRow.setAttribute("aria-pressed", String(scale.by === "row"));
    byTime.setAttribute("aria-pressed", String(scale.by === "time"));
    for (const { c, chip, count } of classes) {
      chip.setAttribute("aria-pressed", String(!off.classes.has(c)));
      const n = m.runs.reduce((sum, r) => sum + r.class.reduce((k, x, i) => k + Number(x === c && (filter.routine || !r.routine[i])), 0), 0);
      count.textContent = n.toLocaleString("en");
      chip.hidden = n === 0;
    }
    found.textContent = filter.find ? `${view.rows.length.toLocaleString("en")} found` : "";
  }

  function search(): void {
    filter.find = find.value;
    update();
  }

  function choose(p: Pick, reveal = true): void {
    chosen = p;
    const row = rowOf(m, p);
    if (view?.lines.some((l) => "fold" in l && l.rows.includes(row))) open.add(row);
    update();
    timeline.show(p);
    if (reveal) list.reveal(p, ...room());
    const first = violations[0]?.side === p.side && violations[0].i === p.i;
    const name = first ? "violation" : `${m.runs.length > 1 ? "ab"[p.side] : ""}${m.runs[p.side].line[p.i]}`;
    history.replaceState(null, "", `#${name}`);
  }

  /** What of the window the list has for itself: on small screens the details lie over its end. */
  function room(): [top: number, bottom: number] {
    const pane = detail.root.getBoundingClientRect();
    const beside = pane.left >= list.root.getBoundingClientRect().right;
    return [Math.max(0, (heads[0] ?? top).getBoundingClientRect().bottom), beside ? innerHeight : Math.min(pane.top, innerHeight)];
  }

  function fromHash(): boolean {
    const [, side, line] = /^#([ab]?)(\d+)$/.exec(location.hash) ?? [];
    const run = side === "b" ? 1 : 0;
    const i = line ? (m.runs[run]?.line.indexOf(Number(line)) ?? -1) : -1;
    if (i >= 0) choose({ side: run, i });
    else if (location.hash === "#violation" && violations[0]) choose(violations[0]);
    else return false;
    return true;
  }

  function step(by: number): void {
    const row = chosen ? view.rows.indexOf(rowOf(m, chosen)) + by : by > 0 ? 0 : view.rows.length - 1;
    const to = view.rows[row];
    if (to !== undefined) choose(inRow(to));
  }

  /** The entry of a row, in the run that was last looked at if it has one. */
  function inRow(row: number): Pick {
    const side = chosen && m.entries[chosen.side][row] >= 0 ? chosen.side : m.entries.findIndex((e) => e[row] >= 0);
    return { side, i: m.entries[side][row] };
  }

  function along(way: "causes" | "effects"): void {
    if (!chosen) return;
    const { side, i } = chosen;
    const shows = visible(view);
    const next = nearest(m.runs[side][way], i, (j) => shows(side, j));
    const to = way === "causes" ? next.at(-1) : next[0];
    if (to !== undefined) choose({ side, i: to });
  }

  function violation(): void {
    const at: number = violations.findIndex((p) => p.side === chosen?.side && p.i === chosen.i);
    const next = violations[(at + 1) % violations.length];
    if (next) choose(next);
  }

  /** Goes to where a stretch that differs begins. */
  function difference(by: number): void {
    const { rows } = view;
    const differs = (k: number) => k >= 0 && k < rows.length && !shared(m, rows[k]);
    for (let k = (chosen ? rows.indexOf(rowOf(m, chosen)) : -1) + by; k >= 0 && k < rows.length; k += by) {
      if (!differs(k) || differs(k - 1)) continue;
      choose(inRow(rows[k]));
      return;
    }
  }

  function only(): void {
    if (!filter.only && view.links.length === 0) return;
    filter.only = filter.only ? undefined : view.chain;
    update();
    if (chosen) timeline.show(chosen);
  }

  function toggleRoutine(): void {
    filter.routine = !filter.routine;
    update();
    if (chosen) timeline.show(chosen);
  }

  function rescale(by: Scale["by"]): void {
    scale = start(by);
    update();
    if (chosen) timeline.show(chosen);
  }

  function zoom(by: number, at = timeline.wide / 2): void {
    scale = fitted(scale.zoom * by);
    timeline.zoom(view, scale, at);
  }

  /** The scale as close to a zoom as it goes, and the buttons for what else there is. */
  function fitted(zoom: number): Scale {
    const [least, most] = limits(m, view.rows, scale.by, timeline.wide);
    const to = Math.max(least, Math.min(most, zoom));
    wider.disabled = whole.disabled = to <= least;
    closer.disabled = to >= most;
    return { ...scale, zoom: to };
  }

  function key(e: KeyboardEvent): void {
    if (e.target === find) {
      if (e.key !== "Escape" && e.key !== "Enter") return;
      // Some browsers empty the field by themselves, and tell nobody once it has lost the focus.
      e.preventDefault();
      if (e.key === "Escape") find.value = "";
      search();
      list.root.focus({ preventScroll: true });
      return;
    }
    if (e.ctrlKey || e.metaKey || e.altKey || help.open) return;
    const does: Record<string, () => void> = {
      ArrowDown: () => step(1),
      j: () => step(1),
      ArrowUp: () => step(-1),
      k: () => step(-1),
      ArrowLeft: () => along("causes"),
      h: () => along("causes"),
      ArrowRight: () => along("effects"),
      l: () => along("effects"),
      v: violation,
      n: () => difference(1),
      p: () => difference(-1),
      c: only,
      r: toggleRoutine,
      t: () => rescale(scale.by === "row" ? "time" : "row"),
      "+": () => zoom(1.5),
      "=": () => zoom(1.5),
      "-": () => zoom(1 / 1.5),
      0: () => zoom(0),
      "/": () => find.focus(),
      "?": () => help.showModal(),
    };
    const run = does[e.key];
    if (!run) return;
    e.preventDefault();
    run();
  }
}
