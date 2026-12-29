import { draw, el, seconds, shapes } from "./dom.ts";
import { firstFrom, PAD, places, type Scale, ticks } from "./scale.ts";
import { type Pick, rowOf, type View } from "./view.ts";

const LANE = 22;
const HEAD = 30;
const NEAR = 14;

interface On {
  choose(p: Pick): void;
  /** Switches a lane off or on, or all others. */
  lane(name: string, others: boolean): void;
  zoom(by: number, at: number): void;
}

/** One lane a node, with a mark for each entry. It draws only what is in sight. */
export class Timeline {
  readonly root = el("section", { className: "timeline", aria: { label: "Timeline" } });
  private readonly names = el("div", { className: "names" });
  private readonly axis = draw("svg", { class: "axis", height: HEAD, "aria-hidden": "true" });
  private readonly marks = draw("svg", { class: "marks", "aria-hidden": "true" });
  private readonly plane = el("div", { className: "plane" }, this.marks);
  private readonly tip = el("div", { className: "tip", hidden: true });
  private view!: View;
  private scale!: Scale;
  private xs: Float64Array[] = [];
  /** For each run where its lanes are down, and where its ruler is. */
  private down: number[][] = [];
  private rulers: number[] = [];
  private due = 0;
  private hovered: Pick | undefined;

  constructor(private readonly on: On) {
    this.root.append(el("div", { className: "corner" }, "seconds"), el("div", { className: "ruler" }, this.axis), this.names, this.plane, this.tip);
    this.root.addEventListener("scroll", () => this.later());
    this.plane.addEventListener("pointermove", (e) => this.hover(this.find(e), e));
    this.plane.addEventListener("pointerleave", () => this.hover(undefined));
    this.plane.addEventListener("click", (e) => {
      const p = this.find(e);
      if (p) on.choose(p);
    });
    this.root.addEventListener(
      "wheel",
      (e) => {
        if (!e.ctrlKey && !e.metaKey) return;
        e.preventDefault();
        on.zoom(Math.exp(-e.deltaY / 120), e.clientX - this.left());
      },
      { passive: false },
    );
    this.pinch();
    new ResizeObserver(() => this.later()).observe(this.root);
  }

  /** How wide what is in sight is. */
  get wide(): number {
    return Math.max(this.root.clientWidth - this.names.offsetWidth, 50);
  }

  lanes(view: View, off: ReadonlySet<string>): void {
    let y = 0;
    const two = view.m.runs.length > 1;
    this.root.classList.toggle("two", two);
    this.names.replaceChildren();
    this.rulers = [];
    this.down = view.m.runs.map((r) => {
      if (two) {
        this.names.append(el("div", { className: "run" }, r.name));
        this.rulers.push(y + HEAD - 11);
        y += HEAD;
      }
      return r.lanes.map((name) => {
        const button = el("button", { type: "button", title: `Switch ${name} off or on. With shift, all others.`, aria: { pressed: String(!off.has(name)) } }, name);
        button.addEventListener("click", (e) => this.on.lane(name, e.shiftKey));
        this.names.append(button);
        y += LANE;
        return y - LANE / 2;
      });
    });
    this.marks.setAttribute("height", String(y));
  }

  render(view: View, scale: Scale): void {
    this.view = view;
    this.scale = scale;
    this.xs = view.m.runs.map((_, side) => places(view.m, view.rows, side, scale));
    const end = Math.max(0, ...this.xs.map((xs) => xs.at(-1) ?? 0));
    this.plane.style.width = `${Math.max(end + PAD, this.wide)}px`;
    this.paint();
  }

  /** Brings a row into sight, or to where it was after a zoom. */
  show(p: Pick, at?: number): void {
    const x = this.x(p);
    if (x === undefined) return;
    const { scrollLeft } = this.root;
    if (at !== undefined) this.root.scrollLeft = x - at;
    else if (x < scrollLeft + 3 * PAD || x > scrollLeft + this.wide - 3 * PAD) this.root.scrollLeft = x - this.wide * 0.7;
    this.paint();
  }

  /** Keeps what is at `at` pixels from the left there as the scale goes to `zoom`. */
  zoom(view: View, scale: Scale, at: number): void {
    const x = PAD + ((this.root.scrollLeft + at - PAD) * scale.zoom) / this.scale.zoom;
    this.render(view, scale);
    this.root.scrollLeft = x - at;
    this.paint();
  }

  private x(p: Pick): number | undefined {
    const k = this.view.rows.indexOf(rowOf(this.view.m, p));
    return k < 0 ? undefined : this.xs[p.side][k];
  }

  private left(): number {
    return this.root.getBoundingClientRect().left + this.names.offsetWidth;
  }

  private later(): void {
    this.due ||= requestAnimationFrame(() => {
      this.due = 0;
      if (this.view) this.paint();
    });
  }

  private paint(): void {
    const { m, rows, lit, links, chosen } = this.view;
    const { scrollLeft: left } = this.root;
    const wide = this.wide;
    const right = left + wide;
    for (const svg of [this.axis, this.marks]) svg.setAttribute("width", String(wide));
    this.root.style.setProperty("--names", `${this.names.offsetWidth}px`);

    const at = (x: number) => (x - left).toFixed(1);
    const paths = new Map<string, string[]>();
    const add = (kind: string, d: string) => {
      const all = paths.get(kind);
      if (all) all.push(d);
      else paths.set(kind, [d]);
    };
    const height = Number(this.marks.getAttribute("height"));
    const texts = m.runs.map((_, side) => {
      const times = ticks(m, rows, side, this.scale, left, right);
      const [top, bottom] = this.rulers.length ? [this.rulers[side] + 6, this.down[side].at(-1) ?? 0] : [0, height];
      for (const t of times) add("grid", `M${at(t.x)} ${top}V${bottom}`);
      return times.map((t) => draw("text", { x: at(t.x), y: this.rulers[side] ?? 19 }, t.label));
    });
    this.axis.replaceChildren(...(this.rulers.length ? [] : texts.flat()));
    for (const ys of this.down) for (const y of ys) add("lane", `M0 ${y}h${wide}`);

    m.runs.forEach((r, side) => {
      const xs = this.xs[side];
      const seen = new Int32Array(r.lanes.length * m.classes.length * 2).fill(-1);
      const end = firstFrom(xs, right + NEAR);
      for (let k = firstFrom(xs, left - NEAR); k < end; k++) {
        const i = m.entries[side][rows[k]];
        if (i < 0) continue;
        const x = xs[k];
        const light = chosen ? lit[side][i] : 1;
        // One mark of a kind is enough for a pixel.
        const slot = (r.lane[i] * m.classes.length + r.class[i]) * 2 + light;
        if (seen[slot] === Math.round(x)) continue;
        seen[slot] = Math.round(x);
        const id = m.classes[r.class[i]][0];
        add(`${light ? "" : "dim "}mark ${id}`, `M${at(x)} ${this.down[side][r.lane[i]]}${shapes[id]}`);
      }
    });

    const column = new Int32Array(m.size);
    if (links.length) for (const [k, row] of rows.entries()) column[row] = k;
    const place = (side: number, i: number): [x: number, y: number] => [this.xs[side][column[m.rows[side][i]]], this.down[side][m.runs[side].lane[i]]];
    for (const { side, cause, effect, near } of links) {
      const [x1, y1] = place(side, cause);
      const [x2, y2] = place(side, effect);
      if (Math.max(x1, x2) < left || Math.min(x1, x2) > right || (Math.abs(x2 - x1) < 1 && y1 === y2)) continue;
      const bend = y1 === y2 ? Math.min(LANE * 0.8, y1 - 1, Math.abs(x2 - x1) / 5) : 0;
      const mid = at((x1 + x2) / 2);
      add(near ? "cause near" : "cause", bend ? `M${at(x1)} ${y1}Q${mid} ${y1 - bend * 2} ${at(x2)} ${y2}` : `M${at(x1)} ${y1}C${mid} ${y1} ${mid} ${y2} ${at(x2)} ${y2}`);
    }

    const order = ["grid", "lane", "dim", "cause", "mark", "mark violation"];
    const rank = (kind: string) => order.findLastIndex((o) => kind.startsWith(o));
    this.marks.replaceChildren(
      ...[...paths].sort(([a], [b]) => rank(a) - rank(b)).map(([kind, d]) => draw("path", { class: kind, d: d.join("") })),
      ...(this.rulers.length ? texts.flat() : []),
      ...[this.hovered, chosen].flatMap((p, n) => this.ring(p, n === 1, left, height)),
    );
  }

  private ring(p: Pick | undefined, chosen: boolean, left: number, height: number): SVGElement[] {
    const x = p && this.x(p);
    if (!p || x === undefined) return [];
    const y = this.down[p.side][this.view.m.runs[p.side].lane[p.i]];
    const ring = draw("circle", { class: chosen ? "ring chosen" : "ring", cx: x - left, cy: y, r: 10 });
    return chosen ? [draw("path", { class: "now", d: `M${x - left} 0v${height}` }), ring] : [ring];
  }

  /** The entry closest to a pointer, on the lane it is over. */
  private find(e: MouseEvent): Pick | undefined {
    const { m, rows } = this.view;
    const box = this.marks.getBoundingClientRect();
    const y = e.clientY - box.top;
    const x = e.clientX - box.left + this.root.scrollLeft;
    for (const [side, ys] of this.down.entries()) {
      const lane = ys.findIndex((at) => Math.abs(at - y) <= LANE / 2);
      if (lane < 0) continue;
      const xs = this.xs[side];
      let best: Pick | undefined;
      let least = NEAR;
      for (let k = firstFrom(xs, x - NEAR); k < xs.length && xs[k] <= x + NEAR; k++) {
        const i = m.entries[side][rows[k]];
        const far = Math.abs(xs[k] - x);
        if (i >= 0 && m.runs[side].lane[i] === lane && far <= least) {
          best = { side, i };
          least = far;
        }
      }
      return best;
    }
    return undefined;
  }

  private hover(p: Pick | undefined, e?: PointerEvent): void {
    this.plane.classList.toggle("over", Boolean(p));
    this.tip.hidden = !p || e?.pointerType === "touch";
    if (p && e) {
      const r = this.view.m.runs[p.side];
      this.tip.replaceChildren(el("b", {}, seconds(r.at[p.i])), ` ${r.lanes[r.lane[p.i]]}`, el("p", {}, r.text[p.i]));
      const { offsetWidth: w, offsetHeight: h } = this.tip;
      this.tip.style.translate = `${Math.max(8, Math.min(e.clientX + 14, innerWidth - w - 8))}px ${e.clientY + 18 + h > innerHeight ? e.clientY - h - 12 : e.clientY + 18}px`;
    }
    if (p?.i === this.hovered?.i && p?.side === this.hovered?.side) return;
    this.hovered = p;
    this.later();
  }

  private pinch(): void {
    let apart = 0;
    const measure = (e: TouchEvent): [apart: number, x: number] => {
      const [a, b] = [e.touches[0], e.touches[1]];
      return [Math.hypot(a.clientX - b.clientX, a.clientY - b.clientY), (a.clientX + b.clientX) / 2 - this.left()];
    };
    this.root.addEventListener("touchstart", (e) => {
      if (e.touches.length === 2) [apart] = measure(e);
    });
    this.root.addEventListener(
      "touchmove",
      (e) => {
        if (e.touches.length !== 2) return;
        e.preventDefault();
        const [now, x] = measure(e);
        this.on.zoom(now / apart, x);
        apart = now;
      },
      { passive: false },
    );
  }
}
