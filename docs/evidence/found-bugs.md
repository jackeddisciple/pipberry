# Bugs the simulator found

Nobody planted these. They were in the code until a seed hit them, and each took several faults at
the wrong moment: the last one showed in 2 of a million seeds. "Broke" is the invariant that caught
it, or an alert that a healthy store gives no reason for. It is the only one that broke in the whole
run, so none of the six lost, changed or doubled an acknowledged record.

| Scenario | Seed | Broke | What happened | Fixed in | Counterexample |
|---|---:|---|---|---|---|
| SC-14 | 7956 | alert | A writer was fenced in the middle of an upload. When it read its segment back, the gc had collected it, and the writer halted as if the store had broken its word. | 0.0.9 [`a357725`](https://github.com/jackeddisciple/pipberry/commit/a35772510b9242763c6884e3ea74eadceb57c695) | [4,944 events](https://jackeddisciple.github.io/pipberry/counterexamples/sc14-0x1f14-1849102568a3.html) |
| SC-14 | 2026122060861 | INV-05 | The first record of a new group did not get written, for the request budget had run out. Readers said that the partition does not exist, which consumers take as final. | 0.1.0 [`2848b9a`](https://github.com/jackeddisciple/pipberry/commit/2848b9a22c414d82e972caa37cbe6f5387c59ba5) | [5,583 events](https://jackeddisciple.github.io/pipberry/counterexamples/sc14-0x1d7be49243d-9a04e0472de2.html) |
| SC-14 | 2026122367364 | alert | A writer lost the answers to its uploads and its slot to another agent, and the gc collected its segment twice. It halted like the first one here. | 0.1.5 [`67192fc`](https://github.com/jackeddisciple/pipberry/commit/67192fc53b04b8adb08aeef7f3983b9ce97e3361) | [5,662 events](https://jackeddisciple.github.io/pipberry/counterexamples/sc14-0x1d7be4dd184-cca790e26132.html) |
| SC-14 | 8000125 | INV-15 | An old heartbeat landed after the last one, the only word of a group that its agent had given up. Nobody took the group over. | 0.1.5 [`023de2a`](https://github.com/jackeddisciple/pipberry/commit/023de2a975c291e2db90e2f4e64a25393e3b35f3) | [5,489 events](https://jackeddisciple.github.io/pipberry/counterexamples/sc14-0x7a127d-93c6ad983613.html) |
| SC-15 | 306 | alert | A takeover that was sent long before landed in a slot that had been pruned. A recovery believed it and halted on a broken chain at the next record. | 0.1.6 [`76ca817`](https://github.com/jackeddisciple/pipberry/commit/76ca817e16989f2bcda9b3ae9713049f84870a21) | [34,473 events](https://jackeddisciple.github.io/pipberry/counterexamples/sc15-0x132-fccd8e2eafb9.html) |
| SC-14 | 202612260294066 | alert | Two deletes of a pruner hung while later ones went through. Another pruner took the two old records in front of the gap for the remains of a damaged log. | 0.1.8 [`0e90aef`](https://github.com/jackeddisciple/pipberry/commit/0e90aef343c05cf6b69b96535465e068dccebaed) | [5,804 events](https://jackeddisciple.github.io/pipberry/counterexamples/sc14-0xb84657cd4db2-e6a13a91c311.html) |

Each run is kept in `testdata/corpus`. `make corpus` replays them, as every pull request does, and
fails if one of them breaks anything again:

```sh
pipberry sim replay --corpus testdata/corpus
```

These are not all of them. What was found before there were bundles, and the four seeds of 100,000
that failed in one night, are only in the changelog of [0.0.8](../../CHANGELOG.md#008---2026-12-14),
[0.0.9](../../CHANGELOG.md#009---2026-12-14) and [0.1.7](../../CHANGELOG.md#017---2026-12-25). How
many seeds have run since is in the [campaigns](campaigns.md), and how fast planted bugs are caught in
the [bug zoo](bug-zoo.md).
