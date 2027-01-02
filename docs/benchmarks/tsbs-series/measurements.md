## 1,000 hosts · 8,640,000 rows

| Build | Rows/s | Load CPU s | Anon + shared MiB | Peak MiB | Disk growth MiB |
|---|---:|---:|---:|---:|---:|
| before | 164,637 | 32.3 | 70.1 | 165.9 | 83.62 |
| after | 165,500 | 32.3 | 63.7 | 182.2 | 83.62 |

| Build | Path | Verified | Read CPU s | First request ms |
|---|---:|---:|---:|---:|
| before | native | 15/15 | 6.61 | 4.57 |
| before | influxql | 15/15 | 7.00 | 1,330.81 |
| after | native | 15/15 | 2.87 | 2.88 |
| after | influxql | 15/15 | 4.81 | 85.72 |

| Family | JSON before | JSON after | Speedup | InfluxQL before | InfluxQL after | Speedup |
|---|---:|---:|---:|---:|---:|---:|
| single-groupby-1-1-1 | 7.69 | 2.14 | 3.60× | 3.13 | 1.99 | 1.57× |
| single-groupby-1-1-12 | 23.02 | 8.28 | 2.78× | 12.46 | 7.23 | 1.72× |
| single-groupby-1-8-1 | 11.96 | 1.98 | 6.05× | 3.37 | 2.11 | 1.59× |
| single-groupby-5-1-1 | 11.62 | 3.07 | 3.78× | 3.80 | 3.38 | 1.12× |
| single-groupby-5-1-12 | 38.27 | 12.55 | 3.05× | 17.30 | 14.29 | 1.21× |
| single-groupby-5-8-1 | 17.29 | 3.19 | 5.41× | 4.66 | 3.21 | 1.45× |
| cpu-max-all-1 | 143.57 | 8.76 | 16.39× | 12.80 | 9.72 | 1.32× |
| cpu-max-all-8 | 51.07 | 9.20 | 5.55× | 14.74 | 10.13 | 1.46× |
| double-groupby-1 | 48.54 | 24.04 | 2.02× | 52.47 | 28.36 | 1.85× |
| double-groupby-5 | 205.25 | 54.18 | 3.79× | 81.50 | 56.82 | 1.43× |
| double-groupby-all | 263.13 | 97.32 | 2.70× | 115.63 | 90.29 | 1.28× |
| high-cpu-1 | 50.11 | 36.65 | 1.37× | 50.09 | 36.21 | 1.38× |
| high-cpu-all | 369.96 | 371.07 | 1.00× | 1,979.36 | 1,984.10 | 1.00× |
| lastpoint | 4.99 | 5.14 | 0.97× | 10.98 | 11.03 | 1.00× |
| groupby-orderby-limit | 8.48 | 9.26 | 0.92× | 9.44 | 8.04 | 1.17× |

## 10,000 hosts · 86,400,000 rows

| Build | Rows/s | Load CPU s | Anon + shared MiB | Peak MiB | Disk growth MiB |
|---|---:|---:|---:|---:|---:|
| before | 138,063 | 333.1 | 239.1 | 1350.7 | 1096.73 |
| after | 142,752 | 332.8 | 248.8 | 1395.0 | 1096.73 |

| Build | Path | Verified | Read CPU s | First request ms |
|---|---:|---:|---:|---:|
| before | native | 15/15 | 116.87 | 60.69 |
| before | influxql | 10/15 | 639.60 | 1,715.36 |
| after | native | 15/15 | 28.00 | 6.13 |
| after | influxql | 15/15 | 47.26 | 912.14 |

| Family | JSON before | JSON after | Speedup | InfluxQL before | InfluxQL after | Speedup |
|---|---:|---:|---:|---:|---:|---:|
| single-groupby-1-1-1 | 53.05 | 4.07 | 13.02× | 67.28 | 4.01 | 16.77× |
| single-groupby-1-1-12 | 858.42 | 31.06 | 27.63× | 796.81 | 30.20 | 26.38× |
| single-groupby-1-8-1 | 111.36 | 4.33 | 25.72× | 113.20 | 4.36 | 25.95× |
| single-groupby-5-1-1 | 65.55 | 6.22 | 10.54× | 60.65 | 6.76 | 8.97× |
| single-groupby-5-1-12 | 1,344.13 | 60.18 | 22.34× | 682.83 | 60.64 | 11.26× |
| single-groupby-5-8-1 | 156.05 | 7.89 | 19.78× | 109.91 | 7.45 | 14.76× |
| cpu-max-all-1 | 1,324.67 | 61.71 | 21.47× | 456.54 | 60.86 | 7.50× |
| cpu-max-all-8 | 468.59 | 74.69 | 6.27× | 849.18 | 72.90 | 11.65× |
| double-groupby-1 | 5,163.32 | 220.11 | 23.46× | — | 305.50 | — |
| double-groupby-5 | 6,316.31 | 567.28 | 11.13× | — | 598.94 | — |
| double-groupby-all | 6,955.59 | 1,131.60 | 6.15× | — | 1,220.66 | — |
| high-cpu-1 | 588.04 | 409.51 | 1.44× | 680.91 | 400.97 | 1.70× |
| high-cpu-all | 4,277.40 | 4,329.45 | 0.99× | 167,326.35 | 18,951.66 | 8.83× |
| lastpoint | 47.27 | 46.04 | 1.03× | — | 127.15 | — |
| groupby-orderby-limit | 58.63 | 65.65 | 0.89× | — | 70.87 | — |
