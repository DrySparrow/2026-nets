import asyncio
import time

def f():
    res = 0
    for i in range(40_000_000):
        res += i**2
    return res

async def evaluate():
    loop = asyncio.get_running_loop()
    x1, x2 = await asyncio.gather(
        loop.run_in_executor(None, f),   # None = ThreadPoolExecutor по умолчанию
        loop.run_in_executor(None, f),
    )
    return x1, x2

async def main():
    start = time.perf_counter()
    f()
    # await evaluate()
    end = time.perf_counter()
    print(end - start)

asyncio.run(main())