"""Run several pieces of work at once, each after the ones it needs."""

from __future__ import annotations

from collections.abc import Callable, Sequence
from concurrent.futures import FIRST_COMPLETED, Future, ThreadPoolExecutor, wait
from typing import TypeVar

T = TypeVar("T")


def run_all(
    needs: Sequence[set[int]],
    jobs: int,
    start: Callable[[int], Callable[[], T]],
    done: Callable[[int, T], None],
) -> None:
    """Run every index of ``needs`` once, at most ``jobs`` at a time, in order where it can.

    ``start`` and ``done`` are called in the caller's thread; what ``start`` returns runs in a
    worker. With one job there is no worker. When a piece raises, or the caller is interrupted,
    nothing new starts, the pieces already running are finished and reported, then it raises.
    """

    if jobs == 1:
        for index in range(len(needs)):
            done(index, start(index)())
        return
    waiting = {index: set(before) for index, before in enumerate(needs)}
    running: dict[Future[T], int] = {}

    def settle() -> None:
        finished, _ = wait(running, return_when=FIRST_COMPLETED)
        for future in sorted(finished, key=lambda f: running[f]):
            index = running.pop(future)
            done(index, future.result())
            for before in waiting.values():
                before.discard(index)

    with ThreadPoolExecutor(jobs, thread_name_prefix="libra") as pool:
        try:
            while waiting or running:
                for index in [i for i, before in waiting.items() if not before]:
                    if len(running) == jobs:
                        break
                    del waiting[index]
                    running[pool.submit(start(index))] = index
                settle()
        except BaseException:
            for future in list(running):
                index = running.pop(future)
                if future.exception() is None:
                    done(index, future.result())
            raise
