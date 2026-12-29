# Install

Releases have binaries for macOS and Linux, on amd64 and arm64, and an image for both. Each archive
holds two programs, `pipberry` and [`pipberry-verify`](verifier.md), which `pipberry verify` runs.
Keep them next to each other or on `PATH`.

## Homebrew

```sh
brew install jackeddisciple/tap/pipberry
```

Homebrew asks before it takes a formula that is not one of its own. This one installs a bottle of the
release, on Linux too, so nothing is compiled.

## A release archive

```sh
version=$(curl -fsSL -o /dev/null -w '%{url_effective}' https://github.com/jackeddisciple/pipberry/releases/latest | sed 's|.*/v||')
os=$(uname -s | tr '[:upper:]' '[:lower:]') arch=$(uname -m | sed 's/x86_64/amd64/;s/aarch64/arm64/')
curl -fsSLO "https://github.com/jackeddisciple/pipberry/releases/download/v$version/pipberry_${version}_${os}_${arch}.tar.gz"
tar xzf "pipberry_${version}_${os}_${arch}.tar.gz"
export PATH="$PWD/pipberry_${version}_${os}_${arch}:$PATH"
```

## Docker

```sh
docker run --rm -p 9090:9090 ghcr.io/jackeddisciple/pipberry dev --listen 0.0.0.0:9090
```

The image has both programs, no shell and a user without rights. An agent with a bucket takes its
[configuration](cli.md#configuration) from a file or from the environment:

```sh
docker run --rm -p 9090:9090 -v "$PWD/pipberry.yaml:/pipberry.yaml:ro" \
  -e PIPBERRY_S3_ACCESS_KEY -e PIPBERRY_S3_SECRET_KEY \
  ghcr.io/jackeddisciple/pipberry server start --config /pipberry.yaml
```

## From source

With Go 1.27.5 or later. The verifier is a module of its own, so it takes two commands:

```sh
go install github.com/jackeddisciple/pipberry/cmd/pipberry@latest
go install github.com/jackeddisciple/pipberry/verifier/cmd/pipberry-verify@latest
```

In a clone, `make build` puts both into `bin/`.

## Is it the real one?

`checksums.txt` names every archive and its SBOM. The release workflow signs it with
[cosign](https://docs.sigstore.dev), without a key that could leak: the signature says which
workflow of which repository made it, for which tag.

```sh
for f in checksums.txt checksums.txt.sigstore.json; do
  curl -fsSLO "https://github.com/jackeddisciple/pipberry/releases/download/v$version/$f"
done
cosign verify-blob checksums.txt --bundle checksums.txt.sigstore.json \
  --certificate-identity "https://github.com/jackeddisciple/pipberry/.github/workflows/release.yml@refs/tags/v$version" \
  --certificate-oidc-issuer https://token.actions.githubusercontent.com
shasum -a 256 --check --ignore-missing checksums.txt
```

`version` is the one from above. The image is signed the same way:

```sh
cosign verify "ghcr.io/jackeddisciple/pipberry:$version" \
  --certificate-identity "https://github.com/jackeddisciple/pipberry/.github/workflows/release.yml@refs/tags/v$version" \
  --certificate-oidc-issuer https://token.actions.githubusercontent.com
```

The [TypeScript client](sdk-typescript.md) comes from npm with a signed statement of the commit and the
workflow that made it. In a project that uses it, `npm audit signatures` checks that.

## The same bytes

Builds are reproducible. In a clone, this gives the program that is in the archive, on any machine:

```sh
git checkout "v$version"
CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -trimpath -ldflags "-s -w -X main.version=$version" ./cmd/pipberry
```
