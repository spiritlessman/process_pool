
from process_pool import ProcessPool


def worker(loop: int = 10**8) -> int:
	return sum([i*i for i in range(loop)])


if __name__ == "__main__":
	n = 3
	pool = ProcessPool(n)
	for _ in range(n):
		pool.append(func=worker)
	pool.run()
