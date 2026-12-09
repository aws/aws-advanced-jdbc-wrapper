# Read-Write Splitting Plugin Performance Results

> **Note:** These results were measured in 2023, with wrapper code up to version 2.0.0 and the original `failover` and `efm` plugins. They have not been re-measured with `failover2`, `efm2` or `efm3`.

### Read-Write Splitting Plugin Postgres Performance Results
| Benchmark                                                   | Average Test Run Overhead Time | Units       | Percentage (%) Increase of Average Test Run Overhead from Baseline |
|-------------------------------------------------------------|--------------------------------|-------------|--------------------------------------------------------------------|
| No Plugin Enabled                                           | 0 (baseline)                   | ms/test-run | 0                                                                  |
| Read-Write Splitting Plugin Enabled                         | +139.0                         | ms/test-run | +0.689                                                             |
| Read-Write Splitting Plugin with Connection Pooling Enabled | +2.8                           | ms/test-run | +0.014                                                             |
