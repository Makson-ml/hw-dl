import subprocess
import time
import sys
import psutil


def profile_script(script_name, runs=3):
    print(f"\n--- Профилирование: {script_name} ({runs} запуска) ---")
    times = []
    mem_peaks = []

    for i in range(runs):
        start_time = time.perf_counter()
        peak = 0
        with subprocess.Popen([sys.executable, script_name], stdout=subprocess.DEVNULL) as proc:
            child = psutil.Process(proc.pid)
            while proc.poll() is None:
                try:
                    memory = child.memory_info()
                except psutil.NoSuchProcess:
                    break
                peak = max(peak, getattr(memory, "peak_wset", memory.rss))
                time.sleep(0.01)
            if proc.wait():
                raise subprocess.CalledProcessError(proc.returncode, proc.args)
        times.append(time.perf_counter() - start_time)
        mem_peaks.append(peak / (1024 * 1024))
        print(f"Попытка {i + 1}: {times[-1]:.4f} с, {mem_peaks[-1]:.2f} MiB")

    avg_time = sum(times) / len(times)
    max_mem = max(mem_peaks)

    print(f"Среднее время: {avg_time:.4f} сек")
    print(f"Пиковая память: {max_mem:.2f} MiB")
    return avg_time, max_mem


if __name__ == "__main__":
    print("Запуск профилирования...")
    mr_time, mr_mem = profile_script("02_mapreduce.py")
    db_time, db_mem = profile_script("03_duckdb.py")

    print("\n=== ИТОГОВАЯ ТАБЛИЦА ДЛЯ ОТЧЕТА ===")
    print(f"{'Подход':<15} | {'Среднее время (сек)':<20} | {'Пик памяти (MiB)':<15}")
    print("-" * 55)
    print(f"{'MapReduce':<15} | {mr_time:<20.4f} | {mr_mem:<15.2f}")
    print(f"{'DuckDB':<15} | {db_time:<20.4f} | {db_mem:<15.2f}")