| workload | brownout | bbolt | sqlite | pebble |
|---|---:|---:|---:|---:|
| durable put, 1 writer | 2.7k ops/s (p99 541us) | 2.5k ops/s (p99 781us) | 4.0k ops/s (p99 588us) | 3.2k ops/s (p99 424us) |
| durable put, 32 writers | 26.0k ops/s (p99 1.4ms) | 2.7k ops/s (p99 14.0ms) | 4.7k ops/s (p99 32.2ms) | 42.8k ops/s (p99 1.3ms) |
| bulk load, batches of 1000 | 237.0k ops/s | 16.2k ops/s | 11.2k ops/s | 391.7k ops/s |
| write amplification, bulk load | 4.0x | n/a | n/a | n/a |
| random get, 8 readers | 1.36M ops/s | 703.0k ops/s | 80.0k ops/s | 197.4k ops/s |
| full scan | 5.17M ops/s | 27.45M ops/s | 1.58M ops/s | 7.77M ops/s |
| disk after bulk load | 57.7 MB | 112.4 MB | 66.7 MB | 54.6 MB |

4 cpus, linux/amd64, go1.26.11, 16-byte keys, 100-byte values, measured 2026-11-28T04:51:18Z
