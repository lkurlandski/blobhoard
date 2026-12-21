# blobhoard

A fast and convenient storage system for machine learning.

Raw files overwhelm shared filesystems. Databases are built for small records. Tar archives make it
hard to find a single object. `blobhoard` is optimized for high-performance machine learning loops
(ultra-fast shuffled streaming), day-to-day operations and analysis (fast random access), and
maintenance/upkeep (write and delete records) for *large, heterogeneous binary data objects*.

## Features

A short list of what `blobhoard` can do, with one line per feature.

## Performance

A small table comparing streaming and random access with raw files, databases, and tar archives,
including where `blobhoard` is slower.

## Install

The requirements and the `pip` commands, with and without PyTorch support.

## Quick Start

A minimal example that creates a store, writes a few objects, reads one back, and streams them all.

## Stores

What a store is, and the ideas the later sections rely on: keys, metadata, deduplication, and
snapshots.

## Writing

How to add, replace, and delete objects, ingest existing datasets, and reclaim space.

## Reading

How to fetch an object, or part of one, by name, and which method to use when.

## Selections

How to choose a subset of a store by its metadata, then split, sample, and save it.

## Streaming

How to train from a store with PyTorch, including shuffling, multiple nodes, and resuming after a
crash.

## Command Line Interface

The most common commands for creating, filling, inspecting, and maintaining a store from the shell.
