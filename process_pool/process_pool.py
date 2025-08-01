"""
Process pool
"""
import asyncio
import multiprocessing
import os
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from multiprocessing import Process, Manager, Pool
from typing import Callable, Any, Iterable, Sequence, Mapping

IS_LAMBDA = True if (
	"AWS_EXECUTION_ENV" in os.environ.keys() and os.environ["AWS_EXECUTION_ENV"].startswith("AWS_Lambda")
) else False


class _MultiprocessingPool:
	def __init__(self, processes: int | None = None):
		"""
		A class to replace multiprocessing.Pool for lambda execution environment.

		Due to the lambda execution environment not having /dev/shm (shared memory for process) support,
		multiprocessing.Queue or multiprocessing.Pool are not available. Please refer the following web page.

		- https://aws.amazon.com/ko/blogs/compute/parallel-processing-in-python-with-aws-lambda/
		"""
		self.proc_limit = processes if processes else multiprocessing.cpu_count()

	def __enter__(self):
		return self

	def __exit__(self, exc_type, exc_value, traceback):
		pass

	@staticmethod
	def _call_and_get_returns(func: Callable, results: Any, index: int) -> Callable:
		# NOTE: The type of results is multiprocessing.managers.ListProxy,
		# but can't import so replace it to Any temporarily.
		def _wrapper(*args, **kwargs) -> None:
			kwargs["results"] = results
			kwargs["index"] = index
			proc = Process(target=func, args=args, kwargs=kwargs)
			proc.start()
			proc.join()
		return _wrapper

	def starmap(self, func: Callable, iterable_args: Iterable) -> list:
		n = sum(1 for _ in iterable_args)
		with ThreadPoolExecutor(max_workers=self.proc_limit) as executor:
			# Shared list for getting results from sub-process.
			# A sub-process appends exactly one result object to this list.
			# If a sub-process has no return value, None will be appended.
			results = Manager().list([None for _ in range(n)])
			threads = [
				executor.submit(self._call_and_get_returns(func, results, i), *args)
				for i, args in enumerate(iterable_args)
			]
			for _ in as_completed(threads):
				pass
			for thread in threads:
				thread.result()
		return list(results)


class ProcessPool:
	def __init__(self, processes: int | None = None) -> None:
		"""
		Provides a process pool for multiprocessing with various function and arguments.
		In environments that do not support shared memory(e.g. /dev/shm), such as AWS Lambda,
		the system will use with `MultiprocessingPool`; otherwise, it will use `multiprocessing.Pool`.

		Parameters
		----------
		processes : int, optional
			Process pool size limitation. If it's set to 0 or None,
			will be set to a number of cores in current system. Defaults to None.
		"""
		self.processes = processes
		self.work_list: list[list[Callable, list | None, dict[str, Any]]] = list()

	@staticmethod
	def _apply_args(
		func: Callable,
		args: Sequence[Any],
		kwargs: Mapping[str, Any],
		# NOTE: The type of results is multiprocessing.managers.ListProxy,
		# but can't import so replace it to list temporarily.
		results: list | None = None,
		index: int | None = None
	) -> Any:
		print("Start child process.")
		start = time.time()
		if asyncio.iscoroutinefunction(func):
			loop = asyncio.get_event_loop()
			result = loop.run_until_complete(func(*args, **kwargs))
		else:
			result = func(*args, **kwargs)
		print(f"Child process has finished in {(time.time() - start):.3f} seconds.")
		if results is None:
			return result
		else:
			results[index] = result

	def append(
		self,
		func: Callable,
		args: list | None = None,
		kwargs: dict[str, Any] | None = None
	) -> None:
		"""
		Append work set(function, arguments, keyword arguments) to list.
		"""
		# Default set
		args = args if args else list()
		kwargs = kwargs if kwargs else dict()
		# Append to list
		self.work_list.append([func, args, kwargs])

	def run(self) -> list:
		"""
		Run processes in parallel within a pool.
		"""
		pool_class = _MultiprocessingPool if IS_LAMBDA else Pool
		start = time.time()
		with pool_class(self.processes) as pool:
			try:
				return pool.starmap(self._apply_args, self.work_list)
			finally:
				print(f"Total time consumed: {(time.time() - start):.3f} seconds")
