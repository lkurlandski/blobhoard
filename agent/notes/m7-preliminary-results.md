# Milestone 7: preliminary results (dev-only)

2026-12-15, at 4409a96 plus the uncommitted harness; Python 3.13.9, 2 x Xeon Gold 6544Y, ext4 on
local NVMe, shared machine (load 4-14). 5% of the objects (about 4 GB per dataset), 3 runs (mixing:
1). Median [min-max]. Cached file metadata was not dropped in cold runs, which favors loose files.
LMDB and SQLite settings were tuned on `large` only; WebDataset and loose files not yet.

Label mixing is not a concern: input that arrives in random order mixes like random batches, and
sorted input has to be shuffled first or reshuffled (`optimize(reshuffle=True)`, checked: works).
Feeding sorted data without either is user error (user, 2026-12-15); do not pursue it further.

### random: large x 0.05 ([3] runs)

| case | system | settings | p50 ms | p99 ms | reads/s | MiB/s | disk/asked |
|---|---|---|---|---|---|---|---|
| what=range cache=cold readers=1 | blobhoard |  | 0.105 [0.105-0.113] | 0.265 [0.262-0.275] | 8744 [8287-8802] | 34 [32-34] | 2.08 [2.08-2.08] |
| what=range cache=cold readers=1 | files |  | 0.081 [0.080-0.082] | 0.103 [0.097-0.183] | 11620 [10752-11867] | 45 [42-46] | 2.01 [2.00-2.01] |
| what=range cache=cold readers=1 | lmdb |  | 3.591 [3.584-3.670] | 21.186 [19.948-21.382] | 194 [190-196] | 1 [1-1] | 893.21 [880.25-894.57] |
| what=range cache=cold readers=1 | sqlite |  | 0.206 [0.203-0.207] | 0.407 [0.402-0.416] | 4680 [4610-4789] | 18 [18-19] | 8.21 [8.19-8.22] |
| what=range cache=warm readers=1 | blobhoard |  | 0.026 [0.025-0.028] | 0.032 [0.031-0.039] | 37798 [33504-38019] | 148 [131-149] | 0.00 [0.00-0.00] |
| what=range cache=warm readers=1 | files |  | 0.004 [0.004-0.004] | 0.005 [0.005-0.006] | 215795 [207977-237632] | 843 [812-928] | 0.00 [0.00-0.00] |
| what=range cache=warm readers=1 | lmdb |  | 0.006 [0.006-0.007] | 0.050 [0.045-0.057] | 96498 [92482-110637] | 377 [361-432] | 0.00 [0.00-0.00] |
| what=range cache=warm readers=1 | sqlite |  | 0.005 [0.005-0.006] | 0.020 [0.018-0.023] | 152271 [127781-153554] | 595 [499-600] | 0.00 [0.00-0.00] |
| what=whole cache=cold readers=1 | blobhoard |  | 2.119 [2.089-2.192] | 14.500 [13.895-14.951] | 337 [333-337] | 1144 [1142-1159] | 1.04 [1.04-1.04] |
| what=whole cache=cold readers=1 | files |  | 2.029 [2.025-2.030] | 14.427 [14.008-15.982] | 339 [338-339] | 1162 [1149-1165] | 1.00 [1.00-1.00] |
| what=whole cache=cold readers=1 | lmdb |  | 3.706 [3.704-3.781] | 23.347 [22.408-24.364] | 185 [185-186] | 639 [625-639] | 1.02 [1.01-1.02] |
| what=whole cache=cold readers=1 | sqlite |  | 4.089 [3.974-4.103] | 24.327 [22.106-25.032] | 174 [172-175] | 601 [582-602] | 1.01 [1.01-1.01] |
| what=whole cache=cold readers=8 | blobhoard |  | 3.397 [3.313-3.507] | 26.327 [25.595-30.393] | 1481 [1423-1525] | 4998 [4794-5129] | 1.00 [1.00-1.00] |
| what=whole cache=cold readers=8 | files |  | 3.415 [3.358-3.593] | 25.933 [24.880-28.648] | 1448 [1386-1506] | 4881 [4661-5081] | 1.00 [1.00-1.00] |
| what=whole cache=cold readers=8 | lmdb |  | 4.516 [4.437-4.670] | 44.659 [44.149-46.384] | 963 [958-967] | 3238 [3231-3257] | 1.00 [1.00-1.00] |
| what=whole cache=cold readers=8 | sqlite |  | 4.690 [4.662-4.785] | 44.930 [44.590-49.908] | 925 [909-958] | 3119 [3066-3220] | 1.00 [1.00-1.00] |
| what=whole cache=warm readers=1 | blobhoard |  | 0.315 [0.310-0.337] | 3.214 [3.057-3.860] | 1886 [1789-1947] | 6495 [6145-6591] | 0.00 [0.00-0.00] |
| what=whole cache=warm readers=1 | files |  | 0.352 [0.350-0.357] | 3.928 [3.817-4.003] | 1641 [1627-1647] | 5589 [5554-5671] | 0.00 [0.00-0.00] |
| what=whole cache=warm readers=1 | lmdb |  | 0.177 [0.173-0.218] | 1.657 [1.623-2.066] | 3126 [2641-3131] | 10739 [8940-10780] | 0.00 [0.00-0.00] |
| what=whole cache=warm readers=1 | sqlite |  | 0.476 [0.454-0.518] | 5.471 [4.771-5.479] | 1222 [1102-1266] | 4135 [3784-4357] | 0.00 [0.00-0.00] |

### random: lognormal_100k x 0.05 ([3] runs)

| case | system | settings | p50 ms | p99 ms | reads/s | MiB/s | disk/asked |
|---|---|---|---|---|---|---|---|
| what=range cache=cold readers=1 | blobhoard |  | 0.106 [0.106-0.109] | 0.418 [0.406-0.536] | 8258 [7761-8260] | 32 [30-32] | 2.85 [2.83-2.85] |
| what=range cache=cold readers=1 | files |  | 0.084 [0.080-0.089] | 0.110 [0.107-0.186] | 11148 [10325-11769] | 44 [40-46] | 2.11 [2.11-2.13] |
| what=range cache=cold readers=1 | lmdb |  | 0.669 [0.648-0.676] | 2.284 [1.936-2.464] | 1383 [1319-1457] | 5 [5-6] | 100.73 [99.09-101.12] |
| what=range cache=cold readers=1 | sqlite |  | 0.214 [0.211-0.214] | 0.435 [0.426-0.438] | 4323 [4323-4447] | 17 [17-17] | 9.05 [8.96-9.21] |
| what=range cache=warm readers=1 | blobhoard |  | 0.027 [0.026-0.027] | 0.033 [0.031-0.035] | 35497 [35286-37231] | 139 [138-145] | 0.00 [0.00-0.00] |
| what=range cache=warm readers=1 | files |  | 0.004 [0.004-0.005] | 0.007 [0.005-0.008] | 197553 [170695-363704] | 772 [667-1421] | 0.00 [0.00-0.00] |
| what=range cache=warm readers=1 | lmdb |  | 0.002 [0.002-0.002] | 0.004 [0.004-0.005] | 404380 [341661-415992] | 1580 [1335-1625] | 0.00 [0.00-0.00] |
| what=range cache=warm readers=1 | sqlite |  | 0.004 [0.004-0.005] | 0.007 [0.007-0.010] | 194144 [151223-201107] | 758 [591-786] | 0.00 [0.00-0.00] |
| what=whole cache=cold readers=1 | blobhoard |  | 0.358 [0.339-0.462] | 1.955 [1.588-2.137] | 2101 [1870-2384] | 332 [301-399] | 1.27 [1.27-1.32] |
| what=whole cache=cold readers=1 | files |  | 0.286 [0.264-0.287] | 1.455 [1.329-1.592] | 2778 [2645-2906] | 459 [426-464] | 1.01 [1.01-1.01] |
| what=whole cache=cold readers=1 | lmdb |  | 0.637 [0.631-0.667] | 2.229 [2.211-2.565] | 1449 [1346-1462] | 229 [225-235] | 2.45 [2.36-2.45] |
| what=whole cache=cold readers=1 | sqlite |  | 0.515 [0.509-0.544] | 2.363 [2.189-3.037] | 1633 [1577-1652] | 264 [258-266] | 1.75 [1.72-1.77] |
| what=whole cache=cold readers=8 | blobhoard |  | 0.445 [0.429-0.504] | 2.052 [1.998-2.327] | 14486 [12485-14940] | 2235 [2033-2318] | 1.20 [1.20-1.21] |
| what=whole cache=cold readers=8 | files |  | 0.359 [0.358-0.376] | 1.776 [1.670-1.890] | 17362 [16169-17636] | 2679 [2632-2737] | 1.01 [1.01-1.01] |
| what=whole cache=cold readers=8 | lmdb |  | 0.673 [0.641-0.785] | 2.974 [2.817-3.382] | 10624 [9108-10749] | 1639 [1483-1668] | 1.79 [1.76-1.80] |
| what=whole cache=cold readers=8 | sqlite |  | 0.626 [0.616-0.627] | 2.884 [2.628-2.981] | 10701 [10604-10777] | 1663 [1660-1726] | 1.52 [1.50-1.52] |
| what=whole cache=warm readers=1 | blobhoard |  | 0.045 [0.043-0.078] | 0.216 [0.177-0.419] | 17653 [10042-18339] | 2895 [1616-2951] | 0.00 [0.00-0.00] |
| what=whole cache=warm readers=1 | files |  | 0.020 [0.018-0.021] | 0.186 [0.134-0.195] | 30517 [30104-36019] | 5102 [4844-5687] | 0.00 [0.00-0.00] |
| what=whole cache=warm readers=1 | lmdb |  | 0.011 [0.007-0.013] | 0.135 [0.073-0.179] | 50336 [41283-75436] | 8099 [6902-11910] | 0.00 [0.00-0.00] |
| what=whole cache=warm readers=1 | sqlite |  | 0.023 [0.023-0.031] | 0.291 [0.290-0.667] | 23475 [16859-23889] | 3772 [2819-3777] | 0.00 [0.00-0.00] |

### stream: large x 0.05 ([3] runs)

| case | system | settings | MiB/s | first item s | CPU s | peak MiB | disk/asked |
|---|---|---|---|---|---|---|---|
| order=shuffled workers=0 | blobhoard |  | 2609 [2531-2851] | 0.094 [0.080-0.096] | 4.0 [3.9-4.2] | 683 [640-704] | 1.00 [1.00-1.00] |
| order=shuffled workers=0 | files |  | 2887 [2763-2959] | 0.008 [0.008-0.010] | 2.0 [2.0-2.1] | 143 [135-184] | 1.00 [1.00-1.00] |
| order=shuffled workers=0 | lmdb |  | 1425 [1397-1511] | 0.010 [0.008-0.010] | 3.7 [3.2-3.9] | 146 [110-152] | 1.00 [1.00-1.00] |
| order=shuffled workers=0 | sqlite |  | 1518 [1443-1540] | 0.010 [0.010-0.016] | 3.7 [3.4-4.0] | 269 [252-285] | 1.00 [1.00-1.00] |
| order=shuffled workers=0 | webdataset |  | 877 [876-951] | 0.481 [0.368-0.503] | 3.9 [3.9-4.1] | 466 [456-514] | 1.00 [1.00-1.00] |
| order=shuffled workers=8 | blobhoard |  | 4889 [4848-5108] | 0.399 [0.398-0.416] | 5.8 [5.6-5.8] | 4900 [4885-4912] | 1.00 [1.00-1.00] |
| order=shuffled workers=8 | files |  | 4589 [4417-4704] | 0.189 [0.175-0.216] | 2.1 [2.1-3.2] | 1395 [1386-1402] | 1.00 [1.00-1.00] |
| order=shuffled workers=8 | lmdb |  | 2977 [2940-3053] | 0.291 [0.286-0.292] | 3.8 [3.8-3.9] | 1392 [1384-1392] | 1.00 [1.00-1.00] |
| order=shuffled workers=8 | sqlite |  | 3031 [2986-3078] | 0.273 [0.271-0.289] | 3.8 [3.6-3.8] | 1545 [1533-1559] | 1.00 [1.00-1.00] |
| order=shuffled workers=8 | webdataset |  | 2851 [2710-2924] | 0.767 [0.753-0.883] | 5.1 [5.0-6.0] | 4003 [3910-4051] | 1.00 [1.00-1.00] |
| order=stored workers=0 | blobhoard |  | 3117 [2940-3174] | 0.072 [0.071-0.073] | 3.6 [3.3-3.6] | 387 [381-421] | 1.00 [1.00-1.00] |
| order=stored workers=0 | files |  | 2916 [2844-2984] | 0.007 [0.006-0.009] | 2.1 [1.9-2.2] | 138 [119-173] | 1.00 [1.00-1.00] |
| order=stored workers=0 | lmdb |  | 1484 [1455-1559] | 0.013 [0.012-0.014] | 3.4 [2.9-3.6] | 115 [115-146] | 1.00 [1.00-1.00] |
| order=stored workers=0 | sqlite |  | 1505 [1456-1548] | 0.013 [0.013-0.016] | 3.6 [3.4-3.8] | 265 [265-327] | 1.00 [1.00-1.00] |
| order=stored workers=0 | webdataset |  | 882 [700-1047] | 0.023 [0.021-0.025] | 3.7 [3.3-5.3] | 113 [96-113] | 1.00 [1.00-1.00] |
| order=stored workers=8 | blobhoard |  | 5135 [5077-5283] | 0.372 [0.369-0.401] | 5.9 [5.8-6.6] | 3080 [3019-3188] | 1.00 [1.00-1.00] |
| order=stored workers=8 | files |  | 4464 [4086-4487] | 0.146 [0.136-0.165] | 2.1 [2.0-3.2] | 1424 [1389-1433] | 1.00 [1.00-1.00] |
| order=stored workers=8 | lmdb |  | 2983 [2766-2984] | 0.181 [0.177-0.181] | 3.8 [3.6-4.6] | 1393 [1392-1415] | 1.00 [1.00-1.00] |
| order=stored workers=8 | sqlite |  | 2793 [2380-2845] | 0.207 [0.181-0.241] | 3.7 [3.6-7.8] | 1552 [1535-1561] | 1.00 [1.00-1.00] |
| order=stored workers=8 | webdataset |  | 3008 [2905-3042] | 0.206 [0.205-0.210] | 4.7 [4.4-4.9] | 1698 [1693-1769] | 1.00 [1.00-1.00] |

### stream: lognormal_100k x 0.05 ([3] runs)

| case | system | settings | MiB/s | first item s | CPU s | peak MiB | disk/asked |
|---|---|---|---|---|---|---|---|
| order=shuffled workers=0 | blobhoard |  | 2872 [2210-3068] | 0.095 [0.094-0.122] | 3.9 [3.4-6.4] | 603 [581-622] | 1.01 [1.01-1.01] |
| order=shuffled workers=0 | files |  | 1103 [1041-1186] | 0.009 [0.007-0.009] | 4.8 [4.0-5.5] | 16 [15-16] | 1.01 [1.01-1.01] |
| order=shuffled workers=0 | lmdb |  | 968 [911-979] | 0.008 [0.008-0.012] | 5.0 [4.8-6.5] | 18 [17-18] | 1.01 [1.01-1.01] |
| order=shuffled workers=0 | sqlite |  | 920 [883-983] | 0.008 [0.008-0.009] | 5.8 [4.9-6.2] | 305 [303-308] | 1.02 [1.02-1.02] |
| order=shuffled workers=0 | webdataset |  | 765 [570-792] | 0.036 [0.030-0.041] | 4.8 [4.5-6.8] | 324 [316-324] | 1.01 [1.01-1.01] |
| order=shuffled workers=8 | blobhoard |  | 3360 [3259-3651] | 0.396 [0.384-0.419] | 7.5 [7.4-8.5] | 4616 [4429-4845] | 1.01 [1.01-1.01] |
| order=shuffled workers=8 | files |  | 2619 [2418-2648] | 0.041 [0.038-0.053] | 2.8 [2.7-4.2] | 1263 [1261-1267] | 1.01 [1.01-1.01] |
| order=shuffled workers=8 | lmdb |  | 2417 [2177-2475] | 0.079 [0.061-0.081] | 5.4 [5.3-7.8] | 1266 [1266-1269] | 1.01 [1.01-1.01] |
| order=shuffled workers=8 | sqlite |  | 2370 [2295-2401] | 0.054 [0.054-0.064] | 4.0 [3.8-4.4] | 1626 [1625-1636] | 1.02 [1.02-1.02] |
| order=shuffled workers=8 | webdataset |  | 2664 [2266-2674] | 0.112 [0.090-0.115] | 6.6 [6.5-9.3] | 3327 [3325-3357] | 1.01 [1.01-1.01] |
| order=stored workers=0 | blobhoard |  | 2458 [2164-2680] | 0.106 [0.093-0.114] | 5.5 [3.7-5.9] | 323 [267-354] | 1.01 [1.01-1.01] |
| order=stored workers=0 | files |  | 1193 [1185-1204] | 0.004 [0.003-0.004] | 4.0 [3.9-4.1] | 16 [15-18] | 1.01 [1.01-1.01] |
| order=stored workers=0 | lmdb |  | 1063 [1024-1157] | 0.004 [0.003-0.005] | 5.1 [4.1-5.5] | 17 [17-19] | 1.01 [1.01-1.01] |
| order=stored workers=0 | sqlite |  | 855 [762-861] | 0.005 [0.004-0.006] | 5.7 [5.4-7.2] | 306 [306-308] | 1.02 [1.02-1.02] |
| order=stored workers=0 | webdataset |  | 940 [674-946] | 0.003 [0.002-0.003] | 3.9 [3.9-5.6] | 15 [15-18] | 1.01 [1.01-1.01] |
| order=stored workers=8 | blobhoard |  | 4486 [4177-4600] | 0.392 [0.369-0.398] | 7.5 [7.3-8.9] | 3294 [3260-3440] | 1.01 [1.01-1.01] |
| order=stored workers=8 | files |  | 2563 [2420-2678] | 0.043 [0.035-0.051] | 3.3 [2.7-4.2] | 1261 [1259-1263] | 1.01 [1.01-1.01] |
| order=stored workers=8 | lmdb |  | 2690 [2654-3212] | 0.043 [0.031-0.045] | 8.0 [4.2-9.1] | 1265 [1263-1265] | 1.01 [1.01-1.01] |
| order=stored workers=8 | sqlite |  | 2767 [2489-2921] | 0.034 [0.033-0.049] | 4.6 [3.8-7.3] | 1537 [1534-1540] | 1.02 [1.02-1.02] |
| order=stored workers=8 | webdataset |  | 2990 [2970-3033] | 0.037 [0.031-0.040] | 5.9 [5.5-6.0] | 1292 [1291-1294] | 1.01 [1.01-1.01] |

### startup: large x 0.05 ([3] runs)

| case | system | settings | ms | of which first read ms |
|---|---|---|---|---|
| cache=cold | blobhoard |  | 5.63 [5.14-8.65] | 4.60 [4.14-7.63] |
| cache=cold | files |  | 2.62 [2.59-4.09] | 2.59 [2.56-4.08] |
| cache=cold | lmdb |  | 6.47 [5.99-10.84] | 5.52 [5.51-10.16] |
| cache=cold | sqlite |  | 5.94 [5.43-8.62] | 5.24 [4.83-8.03] |
| cache=warm | blobhoard |  | 1.75 [1.74-2.56] | 1.20 [1.11-1.72] |
| cache=warm | files |  | 0.49 [0.40-0.59] | 0.46 [0.37-0.57] |
| cache=warm | lmdb |  | 0.94 [0.83-1.22] | 0.53 [0.40-0.57] |
| cache=warm | sqlite |  | 1.01 [0.96-1.49] | 0.53 [0.49-1.07] |

### startup: lognormal_100k x 0.05 ([3] runs)

| case | system | settings | ms | of which first read ms |
|---|---|---|---|---|
| cache=cold | blobhoard |  | 4.63 [4.22-8.93] | 3.28 [2.67-7.61] |
| cache=cold | files |  | 0.72 [0.40-0.99] | 0.69 [0.38-0.97] |
| cache=cold | lmdb |  | 2.18 [1.78-2.64] | 1.71 [0.88-1.93] |
| cache=cold | sqlite |  | 2.34 [1.84-2.92] | 1.85 [1.00-2.13] |
| cache=warm | blobhoard |  | 1.37 [1.06-1.68] | 0.83 [0.65-0.95] |
| cache=warm | files |  | 0.10 [0.07-0.12] | 0.08 [0.03-0.10] |
| cache=warm | lmdb |  | 0.63 [0.37-0.75] | 0.08 [0.08-0.09] |
| cache=warm | sqlite |  | 0.44 [0.36-0.61] | 0.14 [0.05-0.20] |

### mixing: lognormal_100k x 0.05 ([1] runs)

| case | system | settings | median distance | p90 distance | median, random order |
|---|---|---|---|---|---|
| input=shuffled | blobhoard |  | 0.248 | 0.266 | 0.251 |
| input=shuffled | webdataset |  | 0.254 | 0.272 | 0.251 |
| input=sorted | blobhoard |  | 0.394 | 0.524 | 0.251 |
| input=sorted | webdataset |  | 0.738 | 0.808 | 0.251 |
