# ADR-028: A run is looked at in one page that carries everything

- Status: Accepted
- Date: 2026-12-29

## Context

The page of [ADR-033](033-one-shape-per-trace-event.md) was a drawing. It showed what happened, not why:
whoever read it had to find the write behind an acknowledgement among hundreds of rows. Two runs could only
be compared in a terminal. A page that answers questions needs a program in it, and programs in pages tend
to need a server, a framework and a network.

## Decision

- `sim inspect --html` and `sim diff --html` write one file with the viewer and the run in it. It opens from
  a disk, an issue or the site alike. Its content security policy lets it load nothing and run only the
  script it was written with.
- Go decides, the page shows. What an entry says, what led to it and which entries two runs share is worked
  out once, in `internal/inspect`, for the terminal and the page. The viewer (`web/inspector`) places,
  filters and draws.
- An entry's causes are the lines of the trace it could not have happened without: the write behind an
  answer, the commit behind an epoch, the acknowledgement behind a violation. They come from the fields of
  the trace alone, so old bundles have them too.
- `sim diff --without-plant` runs a bundle's schedule again without its planted bug. The recorded run shows
  what the bug does, the other one what a correct agent does with the same faults.
- The viewer is TypeScript with plain DOM and SVG. Its bundle is committed under `internal/inspect/web/dist`
  and embedded, so building Pipberry takes no Node. A test builds it again and compares.
- The page says nothing by color alone. Every class of entry has a shape, and the list of entries can be
  read and stepped through without the drawing.

## Consequences

- Reading a page takes JavaScript. Without it the page names the commands that print the same in a terminal.
- A page of a minimized bundle is about 35 KB, one of the longest run in the corpus, 34,473 entries, 0.8 MB.
- Whoever changes the viewer runs `make inspector` and commits what it writes.
- A link after which nothing went wrong is still only what the trace shows. It names what an entry depends
  on, not who is to blame.

## Alternatives considered

- A viewer that opens a bundle in the browser: traces would be parsed twice, in two languages, and somebody
  who gets a file would need a second one.
- A framework: more bytes than the whole viewer has now, for a page with one screen.
- Building the viewer when Go builds: everybody who runs `go install` would need Node.
