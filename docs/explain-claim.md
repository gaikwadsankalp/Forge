# PostgreSQL claim plan

PostgreSQL 16.11 executed the production claim statement with 100,000 due ready rows in one queue, ten priority values and distinct scheduled times. The test analyzed the table first, used default planner settings and rolled the transaction back after the measurement. Reproduce with `./mvnw -Pbench -Dtest=ClaimPlanIT test`.

The partial `jobs_ready` index supplies the first eligible row in claim order. `LockRows` applies the row lock, and the jobs primary key locates the update target. This single observation measures an uncontended claim against recently populated data.

```text
Update on jobs j  (cost=0.96..9.02 rows=1 width=162) (actual time=0.173..0.175 rows=1 loops=1)
  Buffers: shared hit=20 dirtied=2 written=1
  CTE next
    ->  Limit  (cost=0.42..0.54 rows=1 width=34) (actual time=0.018..0.019 rows=1 loops=1)
          Buffers: shared hit=5
          ->  LockRows  (cost=0.42..12132.38 rows=99990 width=34) (actual time=0.018..0.018 rows=1 loops=1)
                Buffers: shared hit=5
                ->  Index Scan using jobs_ready on jobs  (cost=0.42..11132.48 rows=99990 width=34) (actual time=0.014..0.014 rows=1 loops=1)
                      Index Cond: ((queue = 'bench'::text) AND (run_at <= now()))
                      Filter: (status = 'ready'::text)
                      Buffers: shared hit=4
  ->  Nested Loop  (cost=0.42..8.48 rows=1 width=162) (actual time=0.064..0.065 rows=1 loops=1)
        Buffers: shared hit=9
        ->  CTE Scan on next  (cost=0.00..0.02 rows=1 width=56) (actual time=0.023..0.023 rows=1 loops=1)
              Buffers: shared hit=5
        ->  Index Scan using jobs_pkey on jobs j  (cost=0.42..8.44 rows=1 width=34) (actual time=0.006..0.006 rows=1 loops=1)
              Index Cond: (id = next.id)
              Filter: (status = 'ready'::text)
              Buffers: shared hit=4
Planning:
  Buffers: shared hit=89 read=4
Planning Time: 0.442 ms
Execution Time: 0.250 ms
```
