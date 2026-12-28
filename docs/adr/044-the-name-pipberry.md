# ADR-044: The name is Pipberry

- Status: Accepted
- Date: 2026-12-28

## Context

The first release that people install fixes the name: of the programs, the module path, the image, the
Homebrew formula and the packages. Changing it later breaks every script and every import. So this was
the last good moment to look who else uses it.

## Decision

The name stays Pipberry, the programs are `pipberry` and `pipberry-verify`. Looked up on 2026-12-28:

| Where | Found |
|---|---|
| Homebrew, formulae and casks | free |
| npm, `pipberry` and `@pipberry/client` | free, though nobody can look up who holds a scope |
| PyPI and crates.io | free |
| GitHub, the account `pipberry` | free |
| GitHub, other repositories of that name | one, 4 KB, unrelated, without stars |
| Docker Hub, the account `pipberry` | taken since 2018, never published anything |
| `pipberry.dev`, `.io`, `.org`, `.net` | free |
| `pipberry.com` | registered in 2017, for sale, no product behind it |
| Trademarks, by web search | none of that name; Pipbit, Pipboo, Pipio and Pipbin are software marks that begin alike |

- The image is on `ghcr.io/jackeddisciple/pipberry` and nowhere else. An image of that name on Docker
  Hub is not ours.
- The formula is in a tap, `jackeddisciple/tap/pipberry`. Homebrew's own repository asks for more users
  than a new project has.
- The site is on `jackeddisciple.github.io/pipberry`. No domain is bought.

## Consequences

- The names that are free today are not reserved by this. Whoever wants the npm scope or a domain
  registers it, and until then somebody else can.
- The search for trademarks was one on the web. Nobody queried the registers themselves, and a search
  is no legal clearance. A company that builds on the name should pay for one.

## Alternatives considered

- A name that is free everywhere, `.com` and Docker Hub included: neither is needed, and every module
  path, metric and storage key would change for it.
