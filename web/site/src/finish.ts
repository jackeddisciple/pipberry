import run from "../pictures/finish.json";

/** Two agents that create the same record in the simulator. internal/evidence sees to it that they still do. */
const answers: Record<string, { code: number; says: string }> = {
  ok: { code: 200, says: "OK" },
  precondition_failed: { code: 412, says: "Precondition Failed" },
};

export interface Writer {
  agent: string;
  /** In ms after the first of the two was sent. */
  sent: number;
  landed: number;
  answered: number;
  code: number;
  says: string;
}

const [first, second] = run.writers.map((w): Writer => {
  const answer = answers[w.outcome];
  if (!answer) throw new Error(`no store answers ${w.outcome}`);
  return { agent: w.agent, sent: w.sent / 1e6, landed: w.landed / 1e6, answered: w.answered / 1e6, ...answer };
});
if (!first || !second) throw new Error("it takes two to race");

export const finish = {
  first,
  second,
  gap: second.landed - first.landed,
  file: run.slot.split("/").at(-1),
  command: `pipberry sim run --scenario ${run.scenario} --seed ${run.seed}`,
};
