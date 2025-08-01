# Process Pool

The project `process_pool` was created to use a multiprocessing pool even in environments where shared memory is not supported, 
such as AWS Lambda.

## Usage

```python
from process_pool import ProcessPool

N = 3

pool = ProcessPool(N)
for i in range(N):
	pool.append(func=sum, args=[i*i for i in range(10**3)])
pool.run()
```

