import { type Film, Studio } from "./studio.ts";

const asked = new URLSearchParams(location.search);
const { film } = (await import(`./${asked.get("film")}.ts`)) as { film: Film };
const canvas = document.createElement("canvas");
document.body.append(canvas);
const studio = new Studio(canvas, film, Number(asked.get("scale")), Number(asked.get("turns")));

Object.assign(window, {
  about: { width: canvas.width, height: canvas.height, seconds: film.seconds },
  shoot: (frame: number, rate: number) => {
    studio.shoot(frame, rate);
    return canvas.toDataURL("image/png").slice(22);
  },
});
