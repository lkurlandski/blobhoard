# Benchmark Details

All results behind the [benchmarks](benchmarks.md), and how they were measured.

Speeds are in MiB/s: the median of 5 runs, or 3 for writing. In each column, **bold** marks the fastest system and
every other whose range of runs overlaps with the fastest one's, so that no clear difference was measured. An empty
cell was not measured.

## Results on Lustre

### Shuffled Streaming

| System | 32 KiB | 256 KiB | 2 MiB | 16 MiB | 128 MiB | Mixed |
| --- | --- | --- | --- | --- | --- | --- |
| blobhoard | **10,700** | **31,400** | **29,800** | **33,000** | **30,700** | 24,600 |
| blobhoard, exact shuffle | 3,230 | 18,000 | **35,000** | **34,500** | **30,100** | **34,500** |
| Raw files | 666 | 5,870 | **36,600** | **33,300** | **30,600** | **32,100** |
| WebDataset, 1 GiB shards | 9,740 | 23,500 | **26,100** | **26,600** | 24,600 | 22,300 |
| WebDataset, 16 MiB shards | 8,880 | 29,100 | **37,000** | **33,200** | **25,700** | **31,800** |
| LMDB | 1,950 | 5,080 | 10,400 | 9,940 | 12,000 | 9,350 |
| SQLite | 2,130 | 1,500 | 2,120 | 2,420 | 10,000 | 2,830 |
| HDF5 | 2,480 | 11,000 | 21,500 | 19,200 | 17,900 | 20,800 |
| MDS | 929 | 7,890 | **36,900** | **33,900** | **32,300** | **32,100** |
| MDS, exact shuffle | 792 | 5,880 | 20,400 | **25,200** | **30,500** | **31,100** |

### Streaming a Random Tenth

| System | 32 KiB | 256 KiB | 2 MiB | 16 MiB | 128 MiB | Mixed |
| --- | --- | --- | --- | --- | --- | --- |
| blobhoard | **3,070** | **12,400** | **19,200** | **15,500** | **13,100** | 8,260 |
| Raw files | 591 | 4,690 | **15,700** | **17,900** | **15,500** | **16,900** |
| WebDataset | 1,230 | 2,490 | 2,430 | 2,600 | 1,910 | 2,660 |
| LMDB | 1,340 | 2,790 | 6,640 | 5,760 | 7,200 | 5,470 |
| SQLite | 1,400 | 1,240 | 1,300 | 1,790 | 8,830 | 1,430 |
| HDF5 | 1,630 | 7,520 | **13,300** | **15,300** | **10,900** | **12,700** |
| MDS | 738 | 4,940 | **14,300** | **16,800** | **16,300** | **12,000** |

### Random Access, 1 Process

| System | 32 KiB | 256 KiB | 2 MiB | 16 MiB | 128 MiB | Mixed |
| --- | --- | --- | --- | --- | --- | --- |
| blobhoard | 40 | **319** | **1,500** | **3,300** | 4,650 | **1,440** |
| Raw files | 40 | 275 | 1,230 | **3,430** | **5,580** | **1,260** |
| WebDataset | **50** | 157 | 551 | 1,690 | 4,000 | 633 |
| LMDB | 27 | 110 | 437 | 1,570 | 3,810 | 492 |
| SQLite | 36 | 108 | 442 | 1,240 | 2,860 | 436 |
| HDF5 | **56** | 295 | 1,390 | **3,570** | 4,690 | **1,230** |
| MDS | 34 | 200 | 890 | 2,540 | 3,490 | 1,030 |

### Random Access, 8 Processes

| System | 32 KiB | 256 KiB | 2 MiB | 16 MiB | 128 MiB | Mixed |
| --- | --- | --- | --- | --- | --- | --- |
| blobhoard | **422** | **2,990** | **11,400** | **21,700** | **26,900** | **11,400** |
| Raw files | 265 | 2,210 | 9,290 | **22,100** | **28,900** | 9,710 |
| WebDataset | 410 | 1,230 | 4,190 | 8,120 | 12,900 | 5,000 |
| LMDB | 217 | 899 | 3,420 | 5,140 | 7,360 | 3,930 |
| SQLite | 322 | 848 | 1,140 | 1,830 | 7,520 | 1,310 |
| HDF5 | **440** | 2,330 | **10,500** | **19,000** | 21,000 | 9,560 |
| MDS | 301 | 1,850 | 6,720 | 15,600 | 18,600 | 8,160 |

### Random Access, 32 Objects per Call

| System | 32 KiB | 256 KiB | 2 MiB | 16 MiB | Mixed |
| --- | --- | --- | --- | --- | --- |
| blobhoard | 100 | 919 | 5,210 | 8,280 | 4,500 |
| Raw files | **243** | **1,810** | **7,830** | **17,700** | **6,680** |
| WebDataset | 56 | 162 | 548 | 1,620 | 692 |
| LMDB | 190 | 586 | 699 | 770 | 610 |
| SQLite | **225** | 645 | 856 | 1,520 | 987 |
| HDF5 | 56 | 296 | 1,370 | 3,430 | 1,380 |
| MDS | 202 | 1,200 | 5,010 | 9,390 | 4,980 |

### Cached Reads, Ranges and Writing

| System | Cached, 32 KiB | Cached, 2 MiB | Ranges of 64 KiB | Writing, 1 process | Writing, 8 processes |
| --- | --- | --- | --- | --- | --- |
| blobhoard | 1,050 | 11,600 | **96** | 652 | 2,810 |
| Raw files | 105 | 4,590 | 76 | 1,950 | 7,380 |
| WebDataset | 3,840 | **16,500** | 2.9 | 2,120 | **15,700** |
| LMDB | **9,900** | **16,300** | 6.2 | **4,120** |  |
| SQLite | 2,410 | 2,930 | 31 | 1,810 |  |
| HDF5 | 2,270 | 10,800 | 78 | 3,950 |  |
| MDS | 100 | 3,630 | 1.8 | 2,120 | 13,500 |

## Results on CephFS

### Shuffled Streaming

| System | 32 KiB | 256 KiB | 2 MiB | 16 MiB | 128 MiB | Mixed |
| --- | --- | --- | --- | --- | --- | --- |
| blobhoard | **11,200** | **12,800** | **15,300** | **18,500** | 19,600 | **13,600** |
| blobhoard, exact shuffle | 353 | 2,320 | 12,300 | 15,200 | 19,000 | **12,500** |
| Raw files | 383 | 3,510 | **12,200** | **17,800** | **23,000** | **14,400** |
| WebDataset, 1 GiB shards | 4,410 | **9,270** | **16,000** | 15,300 | 14,000 | **10,700** |
| WebDataset, 16 MiB shards | 3,980 | **7,910** | 11,000 | 12,800 | 14,300 | 9,570 |
| LMDB | 158 | 1,120 | 5,960 | 11,500 | 14,600 | 4,960 |
| SQLite | 290 | 1,640 | 5,340 | 8,210 | 8,600 | 5,550 |
| HDF5 | 125 | 593 | 3,920 | **16,500** | **24,200** | 4,300 |
| MDS | 2,210 | 4,900 | 7,720 | **16,000** | **29,000** | 9,810 |
| MDS, exact shuffle | 121 | 598 | 3,760 | 14,800 | 15,100 | 4,170 |

### Streaming a Random Tenth

| System | 32 KiB | 256 KiB | 2 MiB | 16 MiB | 128 MiB | Mixed |
| --- | --- | --- | --- | --- | --- | --- |
| blobhoard | **1,020** | 1,700 | 5,340 | **10,700** | **11,500** | 6,300 |
| Raw files | 333 | **3,450** | **11,100** | **11,900** | **14,000** | **9,340** |
| WebDataset | **826** | 1,310 | 1,330 | 1,220 | 1,180 | 1,380 |
| LMDB | 160 | 994 | 5,020 | 8,880 | 7,340 | 4,250 |
| SQLite | 252 | 1,490 | 4,250 | 6,840 | 6,140 | 4,630 |
| HDF5 | 112 | 565 | 3,130 | **10,900** | **11,000** | 3,060 |
| MDS | 97 | 541 | 2,610 | 8,830 | **11,200** | 3,040 |

### Random Access, 1 Process

| System | 32 KiB | 256 KiB | 2 MiB | 16 MiB | 128 MiB | Mixed |
| --- | --- | --- | --- | --- | --- | --- |
| blobhoard | 0.7 | 6.7 | 55 | **383** | **1,030** | **61** |
| Raw files | **1.6** | **18** | **83** | **378** | **1,040** | **111** |
| WebDataset | 0.9 | 7.2 | 54 | 186 | 336 | 52 |
| LMDB | 0.6 | 3.6 | 36 | 154 | 307 | 28 |
| SQLite | 0.6 | 4.1 | 32 | 119 | 276 | 32 |
| HDF5 | 1.1 | 7.4 | 60 | **386** | **995** | **62** |
| MDS | 0.5 | 4.1 | 30 | 219 | **773** | 36 |

### Random Access, 8 Processes

| System | 32 KiB | 256 KiB | 2 MiB | 16 MiB | 128 MiB | Mixed |
| --- | --- | --- | --- | --- | --- | --- |
| blobhoard | 6.9 | 56 | 427 | **2,420** | **5,450** | 375 |
| Raw files | **12** | **119** | **639** | **2,670** | **5,760** | **643** |
| WebDataset | 7.3 | 55 | 413 | 1,360 | 2,110 | 346 |
| LMDB | 6.5 | 36 | 380 | 1,260 | 1,900 | 241 |
| SQLite | 5.2 | 44 | 277 | 991 | 1,850 | 262 |
| HDF5 | 8.4 | 59 | 432 | **2,840** | **5,560** | 362 |
| MDS | 5.1 | 34 | 260 | 1,560 | **4,670** | 300 |

### Random Access, 32 Objects per Call

| System | 32 KiB | 256 KiB | 2 MiB | 16 MiB | Mixed |
| --- | --- | --- | --- | --- | --- |
| blobhoard | 3.2 | 57 | 630 | 1,190 | **486** |
| Raw files | **16** | **251** | **1,110** | **2,830** | **896** |
| WebDataset | 0.9 | 7.2 | 56 | 183 | 43 |
| LMDB | 4.3 | 23 | 274 | 1,060 | 161 |
| SQLite | 4.0 | 31 | 226 | 789 | 183 |
| HDF5 | 1.0 | 7.8 | 59 | 390 | 46 |
| MDS | 3.8 | 29 | 213 | 1,320 | 207 |

### Cached Reads, Ranges and Writing

| System | Cached, 32 KiB | Cached, 2 MiB | Ranges of 64 KiB | Writing, 1 process | Writing, 8 processes |
| --- | --- | --- | --- | --- | --- |
| blobhoard | 1,340 | 10,800 | **1.8** | 833 | 1,520 |
| Raw files | 2,630 | 11,700 | **1.7** | 2,390 | 5,680 |
| WebDataset | 3,720 | **15,400** | 0.2 | 2,310 | **7,840** |
| LMDB | **8,560** | **15,000** | 0.2 | **4,070** |  |
| SQLite | 2,330 | 6,630 | 0.5 | 2,050 |  |
| HDF5 | 2,380 | 10,500 | **1.8** | 3,220 |  |
| MDS | 1,340 | 7,500 | 0.4 | 1,860 | 6,610 |

## Shuffling

How random the order of a stream is, from 0 (stored order) to 1 (fully random), on Lustre:

| System | 32 KiB | 256 KiB | 2 MiB | 16 MiB | 128 MiB | Mixed |
| --- | --- | --- | --- | --- | --- | --- |
| blobhoard | 0.65 | 0.67 | 0.80 | 0.97 | 1.00 | 0.69 |
| WebDataset, 16 MiB shards | 0.73 | 0.77 | 0.87 | 0.98 | 1.00 | 0.71 |
| WebDataset, 1 GiB shards | 0.09 | 0.07 | 0.13 | 0.43 | 0.73 | 0.09 |
| MDS | 0.80 | 0.80 | 0.81 | 0.83 | 0.88 | 0.86 |

The remaining systems, and those with exact shuffle, are at 1. CephFS gives the same values, except for
WebDataset with 1 GiB shards at 128 MiB, which reaches 1 there. These large shards are how WebDataset is
commonly used; the 16 MiB shards were added for a fair comparison, and the figures show them.

## Method

### Data

Each dataset has 256 GiB, except for 32 KiB with 128 GiB. Datasets are named by their median object size. Sizes are
log-normal: in all but the mixed dataset, the middle 90% lie between about 0.45 and 2.3 times the median.

| Dataset | Middle 90% | Largest | Objects |
| --- | --- | --- | --- |
| 32 KiB | 14-73 KiB | 0.4 MiB | 3,700,000 |
| 256 KiB | 112-584 KiB | 2.9 MiB | 925,000 |
| 2 MiB | 0.9-4.6 MiB | 18 MiB | 116,000 |
| 16 MiB | 7-36 MiB | 117 MiB | 14,500 |
| 128 MiB | 56-291 MiB | 720 MiB | 1,810 |
| Mixed (median 512 KiB) | 34 KiB-7.5 MiB | 810 MiB | 134,000 |

### Systems

| System | Setup |
| --- | --- |
| blobhoard | `StreamDataset`, `Store.get`, `Store.get_many`, `Writer.put_many` |
| Raw files | One file per object |
| WebDataset | Uncompressed tar shards; `wids` for random access |
| LMDB, SQLite | One database, with the objects as values |
| HDF5 | One file, with all objects in one byte array and a table of offsets |
| MDS | MosaicML Streaming with its default shards of 64 MiB |

A search on each file system found the fastest number of `DataLoader` workers (4 to 64) and the fastest settings of
each system, for each dataset. The results are from separate runs with these settings.

### Measurements

- **Shuffled streaming:** up to 60 s of one epoch. The first 5 s do not count, or the first 2 s if a system
  finishes too early for that.
- **Streaming a random tenth:** several random tenths one after another, start-up included.
- **Random access:** at least 100 different objects, for at least 10 s. For 32 objects per call, the table has the
  fastest way to read them in each system: a loop, threads, hints to the kernel, or `get_many`.
- **Ranges:** 64 KiB from random places in 128 MiB objects.
- **Writing:** a tenth of the 2 MiB dataset, flushed to disk. LMDB, SQLite and HDF5 have one writer only.

### Machines

| | Lustre | CephFS |
| --- | --- | --- |
| Processor | Arm Neoverse-V2, 144 cores | Arm Neoverse-V2, 72 cores |
| Python | 3.12.3 | 3.12.16 |
| Linux | 6.8 | 6.18 |
| SQLite | 3.45.1 | 3.55.0 |

Both ran PyTorch 2.15, webdataset 1.0.2, wids 0.1.11, mosaicml-streaming 0.13.0, h5py 3.16.0, lmdb 3.0.0 and
blobhoard 0.2.0. Two sets of results are from blobhoard 0.3.0: 32 objects per call on Lustre, and random tenths of the
32 KiB, 256 KiB and mixed datasets on CephFS. Each run had one node to itself and 64 GB of memory, page cache
included, so no dataset fits in memory.

### Limitations

- **Cached metadata favours raw files.** The page cache was emptied before cold reads, but dropping cached file
  metadata needs root.
- **The storage is shared** with other users. A measurement was repeated once if the storage was more than 25% slower
  than usual just before or after it. Still slow when repeated were 108 of 1,897 measurements on Lustre and 9 of 1,897
  on CephFS. They are included. Without them, 5 of 264 medians on Lustre change by more than 5%,
  and none on CephFS. The largest change is `blobhoard` streaming a random tenth at 2 MiB on Lustre: 12,900 instead
  of 19,200.
- **Lustre's default striping** puts everything beyond the first 64 GiB of a file on slower flash. That affects LMDB,
  SQLite and HDF5, which keep all objects in one file.
- **One entry had more memory:** WebDataset with 16 MiB shards at 128 MiB on Lustre had 96 GB, because its fastest
  settings did not fit into 64 GB.
