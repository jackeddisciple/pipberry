import { inspector } from "./inspector.ts";
import { model, unpack } from "./run.ts";

const main = document.querySelector("main") as HTMLElement;
const data = document.querySelector("#data") as HTMLTemplateElement;
unpack(data.content.textContent ?? "")
  .then((d) => inspector(main, model(d), d.all))
  .catch((err) => main.append(`This browser cannot show the timeline: ${err}`));
