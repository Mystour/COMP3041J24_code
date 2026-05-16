# COMP3041J Mini-Project 2 Code Package

This package contains the MapReduce baseline analytics, Ray degraded-service detection task, EC2 run log, validation evidence, and output files for Mini-Project 2.

## Environment Used

- Cloud compute: AWS EC2, Amazon Linux 2023, t3.small
- CPU: 2 vCPUs
- Python: 3.9.25
- pandas: 2.3.3
- Ray: 2.51.2
- Swap configured during execution: 2.0 GiB
- Ray chunk count used on EC2: `N_CHUNKS = 2`

## Files

- `run_all.sh`: master script that writes all MapReduce and Ray source files, creates a Python virtual environment, runs correctness checks, and records runtime measurements.
- `mapreduce/job1_request_count/`: mapper, reducer, local runner, and output for request count by service.
- `mapreduce/job2_error_count/`: mapper, reducer, local runner, and output for server error count by service.
- `mapreduce/job3_slow_endpoints/`: mapper, reducer, local runner, full output, and top-10 slow endpoints output.
- `ray_task/ray_degraded_services.txt`: final degraded-service detection output.
- `outputs/run_output.log`: complete EC2 run log from `==== START ====` to `==== END ====`.
- `outputs/evidence.txt`: environment, checksum, package version, swap, and `N_CHUNKS` evidence.

## How To Reproduce

Place the provided dataset in the same directory as `run_all.sh`, then run:

```bash
bash run_all.sh /absolute/path/to/dataset.csv 2>&1 | tee run_output.log
```

On a t3.small instance, set `N_CHUNKS = 2` in the Ray script section before execution.

## Validation Summary

The EC2 run completed all validation checks:

- pandas per-service statistics matched Ray results for total, slow, 5xx, and timeout counts.
- pandas degraded-service list matched Ray degraded-service list.
- Ray 5xx counts matched MapReduce Job 2.
- Ray total slow count matched MapReduce Job 3 total slow count.

Final validation result:

```text
OVERALL: ALL CHECKS PASSED
```

## Key Results

Request count by service:

```text
auth-service             12121
order-service            10937
search-service           10616
notification-service      8412
payment-service           7914
```

Server error count by service:

```text
payment-service           1362
search-service             904
order-service              717
auth-service               436
notification-service       436
```

Top 10 slow endpoints:

```text
search-service,/search/results          1174
search-service,/search/filter           1165
search-service,/search                  1123
search-service,/search/autocomplete     1119
payment-service,/payments                577
payment-service,/payments/refund         526
payment-service,/payments/status         525
payment-service,/payments/confirm        506
order-service,/orders                    256
order-service,/orders/history            229
```

Degraded services:

```text
auth-service,repeated timeout errors
notification-service,repeated timeout errors
order-service,repeated timeout errors
payment-service,high slow request rate; high server error rate; repeated timeout errors
search-service,high slow request rate; repeated timeout errors
```

## Runtime Measurements

Three EC2 runtime measurements were recorded:

```text
run 1: Job1 0.1647s, Job2 0.1127s, Job3 0.1295s, Ray wall 5.7256s
run 2: Job1 0.1647s, Job2 0.1118s, Job3 0.1259s, Ray wall 5.8866s
run 3: Job1 0.1660s, Job2 0.1110s, Job3 0.1271s, Ray wall 6.0196s
```

Median values:

```text
Job1 0.1647s
Job2 0.1118s
Job3 0.1271s
Ray wall 5.8866s
```
