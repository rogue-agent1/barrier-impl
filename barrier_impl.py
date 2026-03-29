#!/usr/bin/env python3
"""barrier_impl - Cyclic barrier, countdown latch, and phaser."""
import threading, time, sys, argparse

class CyclicBarrier:
    def __init__(self, parties, action=None):
        self.parties = parties; self.action = action
        self._count = 0; self._generation = 0
        self._lock = threading.Lock(); self._cond = threading.Condition(self._lock)

    def wait(self, timeout=None):
        with self._cond:
            gen = self._generation
            self._count += 1
            if self._count == self.parties:
                self._count = 0; self._generation += 1
                if self.action: self.action()
                self._cond.notify_all()
                return 0
            while self._generation == gen:
                if not self._cond.wait(timeout):
                    raise TimeoutError("Barrier timeout")
            return self.parties - self._count

class CountdownLatch:
    def __init__(self, count):
        self._count = count
        self._lock = threading.Lock(); self._done = threading.Event()
        if count <= 0: self._done.set()

    def count_down(self):
        with self._lock:
            self._count -= 1
            if self._count <= 0: self._done.set()

    def await_(self, timeout=None):
        return self._done.wait(timeout)

    @property
    def count(self): return self._count

class Phaser:
    def __init__(self, parties=0):
        self._parties = parties; self._arrived = 0; self._phase = 0
        self._lock = threading.Lock(); self._cond = threading.Condition(self._lock)

    def register(self):
        with self._lock: self._parties += 1

    def arrive(self):
        with self._cond:
            self._arrived += 1
            if self._arrived >= self._parties:
                self._phase += 1; self._arrived = 0
                self._cond.notify_all()
            return self._phase

    def arrive_and_await(self, timeout=None):
        with self._cond:
            phase = self._phase
            self._arrived += 1
            if self._arrived >= self._parties:
                self._phase += 1; self._arrived = 0
                self._cond.notify_all()
                return self._phase
            while self._phase == phase:
                if not self._cond.wait(timeout): raise TimeoutError
            return self._phase

    @property
    def phase(self): return self._phase

def demo():
    print("=== Cyclic Barrier ===")
    results = []
    def on_barrier(): results.append(f"barrier tripped at {time.time():.3f}")
    barrier = CyclicBarrier(3, on_barrier)
    def worker(wid):
        for r in range(2):
            time.sleep(0.01 * (wid + 1))
            barrier.wait()
            results.append(f"w{wid} past barrier round {r}")
    threads = [threading.Thread(target=worker, args=(i,)) for i in range(3)]
    for t in threads: t.start()
    for t in threads: t.join()
    print(f"Barrier tripped {len([r for r in results if 'tripped' in r])} times")

    print("\n=== Countdown Latch ===")
    latch = CountdownLatch(3)
    def task(tid):
        time.sleep(0.01 * tid)
        latch.count_down()
    for i in range(3): threading.Thread(target=task, args=(i,)).start()
    latch.await_(timeout=2)
    print(f"Latch opened, count={latch.count}")

    print("\n=== Phaser ===")
    phaser = Phaser(3)
    def phased_worker(wid):
        for _ in range(3):
            time.sleep(0.01)
            phaser.arrive_and_await(timeout=2)
    threads = [threading.Thread(target=phased_worker, args=(i,)) for i in range(3)]
    for t in threads: t.start()
    for t in threads: t.join()
    print(f"Phaser completed {phaser.phase} phases")

def main():
    p = argparse.ArgumentParser(description="Synchronization barriers")
    p.add_argument("--demo", action="store_true")
    args = p.parse_args()
    if args.demo: demo()
    else: p.print_help()

if __name__ == "__main__":
    main()
