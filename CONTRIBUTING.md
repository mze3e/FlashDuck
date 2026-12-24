# Contributing

Bug reports, questions and pull requests are welcome.

## Set up

Python 3.11 or later.

```bash
git clone https://github.com/mze3e/FlashDuck && cd FlashDuck
python -m venv .venv && . .venv/bin/activate   # Windows: .venv\Scripts\activate
pip install -e ".[extensions,dev]"
pytest
ruff check .
```

`pre-commit install` (after `pip install pre-commit`) runs the lint before each commit.

## Pull requests

- Open an issue first for anything large, so we can agree on the shape.
- Keep a pull request to one change, with tests.
- A change to how data is written, copied or restored needs a test that fails
  without it. Losing or corrupting data is the worst thing FlashDuck can do.
- Add a line to [CHANGELOG.md](CHANGELOG.md) under **Unreleased** if users would notice.

## Documentation

The pages in `docs/` are published to <https://mze3e.github.io/FlashDuck/>.

```bash
pip install -r docs/requirements.txt
mkdocs serve
```

## Releasing (maintainers)

1. Set the version in `pyproject.toml` and `flashduck/__init__.py`, and date the
   section in `CHANGELOG.md`. Merge to `main`.
2. Create a GitHub release with the tag `vX.Y.Z` matching the version.
3. The `Publish` workflow builds, checks and uploads it to PyPI.

PyPI trusts the workflow directly ([trusted publishing](https://docs.pypi.org/trusted-publishers/)):
owner `mze3e`, repository `FlashDuck`, workflow `publish.yml`, environment `pypi`. No token is stored.
