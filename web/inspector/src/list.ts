import { el, mark, seconds } from "./dom.ts";
import type { Line } from "./rows.ts";
import { type Pick, rowOf, type View } from "./view.ts";

interface On {
  choose(p: Pick): void;
  open(row: number): void;
}

const SPARE = 12;

/** The rows as text. The window scrolls it, and only rows in sight are in the page. */
export class List {
  readonly root = el("div", { className: "list", tabIndex: 0, aria: { role: "listbox", label: "Entries" } });
  private view!: View;
  private high = 0;
  private readonly made = new Map<number, HTMLElement>();
  private due = 0;
  private whole = false;

  constructor(private readonly on: On) {
    const later = () => {
      this.due ||= requestAnimationFrame(() => {
        this.due = 0;
        this.paint();
      });
    };
    addEventListener("scroll", later, { passive: true });
    addEventListener("resize", () => {
      this.made.clear();
      later();
    });
    // Paper does not scroll.
    addEventListener("beforeprint", () => this.print(true));
    addEventListener("afterprint", () => this.print(false));
    this.root.addEventListener("click", (e) => this.click(e));
  }

  render(view: View): void {
    this.view = view;
    this.made.clear();
    this.paint();
  }

  /** Scrolls the chosen row to where nothing covers it: below `top` and above `bottom`. */
  reveal(p: Pick, top: number, bottom: number): void {
    const n = this.lineOf(p);
    const y = this.root.getBoundingClientRect().top + n * this.high;
    if (y < top) scrollBy(0, y - top - this.high);
    else if (y + this.high > bottom) scrollBy(0, y + this.high - bottom + this.high);
    this.paint();
  }

  private lineOf(p: Pick): number {
    const row = rowOf(this.view.m, p);
    return this.view.lines.findIndex((l) => ("row" in l ? l.row === row : l.rows.includes(row)));
  }

  private print(whole: boolean): void {
    this.whole = whole;
    this.made.clear();
    this.paint();
  }

  private paint(): void {
    const { lines, chosen } = this.view;
    this.high = Number.parseFloat(getComputedStyle(this.root).getPropertyValue("--row"));
    this.root.style.height = `${lines.length * this.high}px`;
    const { top } = this.root.getBoundingClientRect();
    const from = this.whole ? 0 : Math.max(0, Math.floor(-top / this.high) - SPARE);
    const to = this.whole ? lines.length : Math.min(lines.length, Math.ceil((innerHeight - top) / this.high) + SPARE);
    for (const n of this.made.keys()) if (n < from || n >= to) this.made.delete(n);
    for (let n = from; n < to; n++) if (!this.made.has(n)) this.made.set(n, this.make(lines[n], n));
    this.root.replaceChildren(...[...this.made].sort(([a], [b]) => a - b).map(([, e]) => e));
    if (chosen) this.root.setAttribute("aria-activedescendant", `row${rowOf(this.view.m, chosen)}`);
    else this.root.removeAttribute("aria-activedescendant");
  }

  private make(line: Line, n: number): HTMLElement {
    const { m, chosen, lit, lines } = this.view;
    const about = { role: "option", posinset: String(n + 1), setsize: String(lines.length) };
    let e: HTMLElement;
    if ("fold" in line) {
      e = el("div", { className: "fold", aria: { ...about, selected: "false" } }, `${line.rows.length.toLocaleString("en")} the same in both`);
      e.dataset.fold = String(line.fold);
    } else {
      const here = chosen && rowOf(m, chosen) === line.row;
      const light = !chosen || m.entries.some((entries, side) => entries[line.row] >= 0 && lit[side][entries[line.row]]);
      e = el("div", { id: `row${line.row}`, className: light ? "row" : "row dim", aria: { ...about, selected: String(Boolean(here)) } });
      m.entries.forEach((entries, side) => {
        const half = this.entry(side, entries[line.row]);
        if (here && chosen.side === side) half.classList.add("here");
        e.append(half);
      });
    }
    e.style.translate = `0 ${n * this.high}px`;
    return e;
  }

  private entry(side: number, i: number): HTMLElement {
    const { m } = this.view;
    const r = m.runs[side];
    if (i < 0) return el("div", { className: "none" });
    const [id, name] = m.classes[r.class[i]];
    const icon = mark(id);
    const who = el("span", { className: "who" }, r.lanes[r.lane[i]]);
    who.dataset.run = r.name;
    const e = el("div", { className: `entry ${id}` }, el("span", { className: "at" }, seconds(r.at[i])), icon, who, el("span", { className: "what", title: r.text[i] }, r.text[i]));
    icon.setAttribute("aria-hidden", "false");
    icon.setAttribute("aria-label", name);
    icon.setAttribute("role", "img");
    e.dataset.side = String(side);
    e.dataset.entry = String(i);
    return e;
  }

  private click(e: MouseEvent): void {
    const fold = (e.target as Element).closest<HTMLElement>(".fold");
    if (fold) this.on.open(Number(fold.dataset.fold));
    const row = (e.target as Element).closest(".row");
    const entry = (e.target as Element).closest<HTMLElement>(".entry") ?? row?.querySelector<HTMLElement>(".entry");
    if (entry && !getSelection()?.toString()) this.on.choose({ side: Number(entry.dataset.side), i: Number(entry.dataset.entry) });
  }
}
