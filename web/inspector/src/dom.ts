type Props<T> = { [K in keyof T]?: T[K] } & { aria?: Record<string, string> };

/** Makes an element. Text goes in as text, so that nothing in a trace can be markup. */
export function el<K extends keyof HTMLElementTagNameMap>(
  tag: K,
  { aria, ...props }: Props<HTMLElementTagNameMap[K]> = {},
  ...inside: (Node | string)[]
): HTMLElementTagNameMap[K] {
  const e = Object.assign(document.createElement(tag), props);
  for (const [k, v] of Object.entries(aria ?? {})) e.setAttribute(k === "role" ? k : `aria-${k}`, v);
  e.append(...inside);
  return e;
}

/** Makes an SVG element. Its namespace is an address, and the page holds none, so the page's own drawing lends it. */
export function draw<K extends keyof SVGElementTagNameMap>(tag: K, attributes: Record<string, string | number> = {}, ...inside: (Node | string)[]): SVGElementTagNameMap[K] {
  const e = document.createElementNS((document.querySelector("svg") as SVGSVGElement).namespaceURI, tag) as SVGElementTagNameMap[K];
  for (const [k, v] of Object.entries(attributes)) e.setAttribute(k, String(v));
  e.append(...inside);
  return e;
}

/** What marks a class: a shape as well as a color, drawn around the point a path has come to. */
export const shapes: Record<string, string> = {
  violation: "m-5-5l10 10m0-10l-10 10",
  epoch: "m0-6.5l6.5 6.5l-6.5 6.5l-6.5-6.5z",
  commit: "m-4.5-4.5h9v9h-9z",
  write: "m-4-4h8v8h-8z",
  ack: "m-5.5 .5l3.5 3.5l7-8",
  read: "m-4 0a4 4 0 1 0 8 0a4 4 0 1 0-8 0",
  fault: "m0-6v7m0 4.5v.1",
  node: "m0-5.5l5.5 10h-11z",
  step: "m-2.5 0a2.5 2.5 0 1 0 5 0a2.5 2.5 0 1 0-5 0",
};

export const mark = (id: string): SVGSVGElement =>
  draw("svg", { viewBox: "-8 -8 16 16", class: "mark", "aria-hidden": "true" }, draw("path", { class: id, d: `M0 0${shapes[id]}` }));

/** To the microsecond, and rounded as in a terminal. */
export const seconds = (ns: number): string => (Math.round(ns / 1e3) / 1e6).toFixed(6);

export const upper = (s: string): string => s.slice(0, 1).toUpperCase() + s.slice(1);
