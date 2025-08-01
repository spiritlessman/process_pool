# Process Pool

The project `process_pool` was created to use a multiprocessing pool even in environments where shared memory is not supported, 
such as AWS Lambda.

## Usage

```python
from process_pool import ProcessPool
from time import sleep

N = 3

pool = ProcessPool(N)
for i in range(N):
	pool.append(func=sleep, args=[i])
pool.run()
```

