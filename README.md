# blobhoard

A sharded, content-addressed store for large binary objects (hundreds of KB to many GB each),
built for collections of millions of objects on parallel filesystems such as Lustre and GPFS.

**Status: pre-alpha, design phase.** There is no usable API yet and the on-disk format is not
stable.

## Development

Development happens on the `dev` branch; `main` holds released versions only.
Pull requests should target `dev`.

```console
uv sync
uv run pytest            # tests (add --run-slow for large-object tests)
uv run ruff check .      # lint
uv run ruff format .     # format
uv run ty check          # type check (all rules are errors)
uv run pre-commit install
```

Tests use generated synthetic data only (`tests/synthetic.py`). Benchmarks on a real dataset are
opt-in: set `BLOBHOARD_REAL_DATA=/path/to/data`.
