# Two of a million

*28 December 2026*

Pipberry is a distributed log with no disks to replicate and no metadata service to run: the records,
and everything that is known about them, live in one bucket. This is how that works, and how a bug
turned up in it that takes a million tries to show itself twice.

## One request decides

Each group of partitions has a chain of numbered objects in the bucket. Whoever wants to append creates
the next one:

```http
PUT /cg/orders.g0/log/00000000000000000046.json
If-None-Match: *
```

The store takes it if nobody else has. Everybody after that gets a `412`. This one answer gives the log
its order, the records their offsets and the group its owner: an agent that takes over creates a record
that says so, and the agent before it finds its next slot taken. It stands in for the lock, the leader
and the vote that a log on disks needs. The [commit protocol](../protocols/commit.md) has the details.

## Where it gets hard

The request is simple. What happens around it is not.

- **No answer is not a no.** A create can time out and land all the same. The agent must not acknowledge
  the records then, and must not write them again under the next number either. It sends the same bytes
  again, or reads back what is there.
- **Nobody is dead for sure.** An agent can freeze for a minute and go on in the middle of what it was
  doing, certain that the group is still its own.
- **What nobody names is not garbage yet.** The commit that names a segment can still be on its way
  while the garbage collector looks at it.

Each of these is a check that is easy to leave out. The program still passes every test on a healthy
store without it.

## A cluster in one thread

So the code that decides has no clock, no network and no threads of its own. In production an object
store and a real clock feed it. The [simulator](../simulation.md) feeds the same code from a store, a
network and clocks that it makes up, all of them drawn from one number, the seed. It loses answers, delivers requests
long after they were given up, freezes agents, makes clocks jump and kills processes. In every run it
checks [sixteen invariants](../simulation.md#checks), such as that a record that was acknowledged is in
the log at its offset.

A seed does the same on every machine. What fails on a server at night fails in the same way on a laptop
in the morning.

Whether that finds anything can be tried out. Twenty-eight mistakes of the kind above were
[planted in the code](../evidence/bug-zoo.md) on purpose, one at a time. All of them were caught, each
within a median of ten seeds or fewer.

## Two of a million

The bugs that nobody planted take longer. A million seeds run before a release, and on the day before
0.1.8 two of them failed.

Pruning deletes old commit records from the front of a log, several at once. A run that finds a gap in
the chain has to tell whether another run is busy there or whether the store has lost a record. It went
by what was left in front of the gap: no more than a run has deletes under way, and somebody is at work.
But it took that number from its own settings. In those two seeds a pair of runs with different settings
met on one log. The first two deletes of one hung while later ones went through, and the other raised the
alert for a damaged chain.

Nothing was damaged and nothing was lost. It was a false alarm of the kind that gets somebody out of bed,
and it took two runs, two stuck requests and the wrong second. Nobody would have thought of a test for
it. The [fix](https://github.com/jackeddisciple/pipberry/commit/0e90aef343c05cf6b69b96535465e068dccebaed)
is a limit that all runs share. The seed is kept and runs again with every change.

It is [the sixth of its kind](../evidence/found-bugs.md). None of the six lost, changed or doubled a
record that had been acknowledged.

## What this does not show

A [million seeds](../evidence/campaigns.md) are no proof. A mistake that takes ten million can still be in
there. And the store in a simulation is made up, however mean it is. So there is a
[lab](../evidence/providers.md) that finds out what a real one does, on MinIO and Cloudflare R2 so far,
and a [day of load and crashes](../evidence/b15-soak.md) with real processes. AWS S3 has not been tested.
Pipberry is experimental, and its [known limits](../limitations.md) are the first thing to read before
trusting it with anything.

## Break it yourself

The [recording on the front page](https://jackeddisciple.github.io/pipberry/#demo) takes a check out of
the garbage collector and watches what happens. A run fails, replays, shrinks from 43,549 events to 98
that can be read line by line, and is held against the bucket it left behind. All of it takes two
minutes. [`scripts/demo.sh`](../../scripts/demo.sh) does the same on your machine, and a released binary
has a bug of its own to look for:

```sh
brew install jackeddisciple/tap/pipberry
pipberry sim run --scenario SC-11 --seed 53 --plant gc-skips-slot-check
```
