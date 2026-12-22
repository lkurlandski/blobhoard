# API Reference

Everything here except the PyTorch datasets is imported from `blobhoard` itself.

## Opening and Creating

```{eval-rst}
.. autofunction:: blobhoard.create
.. autofunction:: blobhoard.open
```

## Keys and Digests

Most methods take a `ref`, which is either a key (a `str`) or a `Digest`, the SHA-256 of an object's
content. `Writer.put` takes its `source` as bytes, a readable binary file or a `Path`. Metadata columns
have the type `int`, `float`, `str` or `bytes`, and any value can be `None`.

```{eval-rst}
.. autoclass:: blobhoard.Digest
```

## Reading

```{eval-rst}
.. autoclass:: blobhoard.Store()
.. autoclass:: blobhoard.ObjectReader()
.. autoclass:: blobhoard.ObjectInfo()
.. autoclass:: blobhoard.RecordInfo()
.. autoclass:: blobhoard.SnapshotInfo()
```

## Writing

```{eval-rst}
.. autoclass:: blobhoard.Writer()
.. autoclass:: blobhoard.IngestSource()
.. autoclass:: blobhoard.GcReport()
```

## Selections and Streams

```{eval-rst}
.. autoclass:: blobhoard.Selection()
.. autoclass:: blobhoard.SelectionSpec()
.. autoclass:: blobhoard.Stream()
.. autoclass:: blobhoard.Item()
.. autoclass:: blobhoard.StreamState()
```

## PyTorch

```{eval-rst}
.. autoclass:: blobhoard.torch.StreamDataset
.. autoclass:: blobhoard.torch.MapDataset
```

## Verification

```{eval-rst}
.. autoclass:: blobhoard.VerifyReport()
.. autoclass:: blobhoard.Problem()
```

## Errors

```{eval-rst}
.. autoexception:: blobhoard.BlobhoardError
.. autoexception:: blobhoard.FormatError
.. autoexception:: blobhoard.IntegrityError
.. autoexception:: blobhoard.LockedError
.. autoexception:: blobhoard.ConcurrentCommitError
.. autoexception:: blobhoard.SnapshotExpiredError
```
