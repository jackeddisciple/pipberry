import { el, mark, seconds, upper } from "./dom.ts";
import { nearest } from "./graph.ts";
import { type Links, linked } from "./run.ts";
import { beside, type Pick, type View, visible } from "./view.ts";

interface On {
  choose(p: Pick): void;
  step(by: number): void;
  only(): void;
  routine(): void;
}

const MOST = 6;

/** All there is to know of the chosen entry: its words, what led to it, what it led to, and its line of the trace. */
export class Detail {
  private readonly text = el("div", { className: "text", tabIndex: -1 });
  private readonly title = el("h2");
  private readonly only = this.button("Only this chain", "Only what led to it and what it led to (c)", () => this.on.only());
  private readonly head = el(
    "div",
    { className: "about" },
    this.title,
    el(
      "span",
      { className: "group" },
      this.button("↑", "The entry before (↑)", () => this.on.step(-1)),
      this.button("↓", "The entry after (↓)", () => this.on.step(1)),
    ),
    this.only,
  );
  readonly root = el("aside", { className: "detail", aria: { label: "The chosen entry" } }, this.head, this.text);

  constructor(private readonly on: On) {}

  private button(label: string, title: string, does: () => void): HTMLButtonElement {
    const b = el("button", { type: "button", className: "pill", title }, label);
    if (label.length === 1) b.setAttribute("aria-label", title.replace(/ \(.*/, ""));
    b.addEventListener("click", does);
    return b;
  }

  render(view: View, only: boolean): void {
    const { chosen } = view;
    // What is about to go may have the focus.
    const had = this.text.contains(document.activeElement);
    this.only.setAttribute("aria-pressed", String(only));
    this.only.disabled = !only && view.links.length === 0;
    this.text.replaceChildren(...(chosen ? this.about(view, chosen) : [el("p", { className: "quiet" }, "Pick an entry to see what led to it, and what it led to.")]));
    this.text.scrollTop = 0;
    if (had) this.text.focus({ preventScroll: true });
  }

  private about(view: View, { side, i }: Pick): Node[] {
    const { m } = view;
    const r = m.runs[side];
    const [id, name] = m.classes[r.class[i]];
    this.title.replaceChildren(mark(id), upper(name));
    const out: Node[] = [el("p", { className: "said" }, r.text[i]), el("p", { className: "quiet" }, `${seconds(r.at[i])} s on ${r.lanes[r.lane[i]]}${r.name && `, ${r.name}`}`)];
    m.runs.forEach((other, there) => {
      if (there === side) return;
      const j = beside(m, { side, i }, there);
      const go = el("button", { type: "button", className: "link" }, `the same at ${j < 0 ? "" : seconds(other.at[j])} s`);
      go.addEventListener("click", () => this.on.choose({ side: there, i: j }));
      out.push(el("p", { className: "quiet" }, `${upper(other.name)}: `, j < 0 ? "nothing like it" : go));
    });

    const shows = visible(view);
    let past = false;
    const list = (title: string, links: Links, none: string) => {
      const all = nearest(links, i, (j) => shows(side, j));
      const direct = new Set(linked(links, i));
      past ||= all.some((j) => !direct.has(j)) || (all.length === 0 && direct.size > 0);
      if (all.length === 0 && !none) return;
      const items = all.slice(0, MOST).map((j) => {
        const button = el(
          "button",
          { type: "button" },
          el("span", { className: "at" }, seconds(r.at[j])),
          mark(m.classes[r.class[j]][0]),
          el("span", {}, `${r.lanes[r.lane[j]]}: ${r.text[j]}`),
        );
        button.addEventListener("click", () => this.on.choose({ side, i: j }));
        return el("li", {}, button);
      });
      if (all.length > MOST) items.push(el("li", { className: "quiet" }, `and ${(all.length - MOST).toLocaleString("en")} more`));
      out.push(el("h3", {}, title), all.length ? el("ul", {}, ...items) : el("p", { className: "quiet" }, direct.size ? "Only entries that do not show." : none));
    };
    list("What led to it", r.causes, "Nothing the trace knows of.");
    list("What it led to", r.effects, "");
    if (past) {
      const more = el("button", { type: "button", className: "link" }, "Show the steps between");
      more.addEventListener("click", () => this.on.routine());
      out.push(el("p", {}, more));
    }
    if (r.raw[i]) out.push(el("h3", {}, `Line ${r.line[i].toLocaleString("en")} of ${r.lines.toLocaleString("en")}`), el("pre", { tabIndex: 0 }, r.raw[i]));
    return out;
  }
}
