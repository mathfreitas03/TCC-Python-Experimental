import argparse
import csv
import itertools
import math
import cmath
import random
import multiprocessing as mp
import os
import time
from time import sleep
import psutil
from concurrent.futures import ThreadPoolExecutor, ProcessPoolExecutor
from resource_monitor import ExternalResourceMonitor

class Environment:
    def __init__(self, executor_type="thread", num_workers=1):
        self.executor = None
        self.num_workers = num_workers
        self.set_executor(executor_type)

    def set_executor(self, arg: str):
        if arg == 'process':
            self.executor = ProcessPoolExecutor(max_workers=self.num_workers)
        elif arg == 'thread':
            self.executor = ThreadPoolExecutor(max_workers=self.num_workers)
        else:
            raise ValueError("Executor não definido")


def fft_iterative_clean(x):
    """Implementação iterativa pura em Python da FFT (Cooley-Tukey)."""
    n = len(x)
    if n <= 1:
        return x
    
    a = list(x)
    j = 0
    for i in range(n - 1):
        if i < j:
            a[i], a[j] = a[j], a[i]
        bit = n >> 1
        while j & bit:
            j ^= bit
            bit >>= 1
        j ^= bit
        
    length = 2
    while length <= n:
        half_length = length // 2
        angle = -2 * math.pi / length
        w_step = cmath.rect(1, angle)
        
        for i in range(0, n, length):
            w = 1.0 + 0j
            for k in range(half_length):
                u = a[i + k]
                v = a[i + k + half_length] * w
                a[i + k] = u + v
                a[i + k + half_length] = u - v
                w *= w_step
        length *= 2
        
    return a


def divide_signals(total_signals, num_blocks, signal_size):
    """Gera um lote determinístico de sinais e os divide uniformemente entre os blocos."""
    # Sementes fixas garantem a mesma carga de dados em todas as execuções
    rng = random.Random(42)
    all_signals = []
    for _ in range(total_signals):
        sig = [complex(rng.random(), rng.random()) for _ in range(signal_size)]
        all_signals.append(sig)
    
    chunk_size = math.ceil(total_signals / num_blocks)
    chunks = []
    for i in range(0, total_signals, chunk_size):
        chunks.append(all_signals[i:i + chunk_size])
        
    return chunks


def worker_task(signals_chunk):
    for sig in signals_chunk:
        fft_iterative_clean(sig)


def run_single_fft_worker(args):
    """Executa a medição de uma réplica do benchmark FFT e calcula médias de CPU e RAM."""
    t0 = time.time()
    total_ram_mb = psutil.virtual_memory().total / (1024 * 1024)

    monitor = ExternalResourceMonitor(target_pid=os.getpid(), interval=0.02)
    monitor.start()

    env = Environment(executor_type=args.executor, num_workers=args.workers)
    
    total_signals = 16384   # Carga total de sinais no lote
    signal_size = 1024     # Tamanho de cada sinal (potência de 2 exigida pelo algoritmo)
    chunks = divide_signals(total_signals, args.blocks, signal_size)
    
    results = env.executor.map(worker_task, chunks)
    results = list(results) 
    
    env.executor.shutdown(wait=True)

    monitor.stop()
    monitor.join(timeout=2.0)

    tf = time.time() - t0

    cpu_samples_pct = []
    while not monitor.cpu_samples.empty():
        cpu_samples_pct.append(monitor.cpu_samples.get())

    ram_samples_mb = []
    while not monitor.ram_samples.empty():
        ram_samples_mb.append(monitor.ram_samples.get())

    ram_samples_pct = [(mb / total_ram_mb) * 100 for mb in ram_samples_mb]

    ram_mb_media = sum(ram_samples_mb) / len(ram_samples_mb) if ram_samples_mb else 0.0
    cpu_pct_media = sum(cpu_samples_pct) / len(cpu_samples_pct) if cpu_samples_pct else 0.0
    ram_pct_media = sum(ram_samples_pct) / len(ram_samples_pct) if ram_samples_pct else 0.0

    print(f"RESULT:{tf:.6f},{cpu_pct_media:.2f},{ram_pct_media:.2f},{ram_mb_media:.2f}", flush=True)


# Orquestrador do benchmark

ENV_TRADITIONAL = os.path.join("venv_traditional", "Scripts", "python.exe")
ENV_FREETHREADED = os.path.join("venv_free_threaded", "Scripts", "python.exe")

NUM_REPLICACOES = 10
initial_number_of_workers = 1
max_number_of_workers = os.cpu_count() or 4

factores = {
    "python_impl": ["free-threaded", "traditional"],
    "mechanism": ["process", "thread"],
    "workers": [initial_number_of_workers, 2, 4, 8],
}

experimentos = list(itertools.product(
    factores["python_impl"],
    factores["mechanism"],
    factores["workers"]
))

def executar_replica_orquestrada(exe_target, mech, workers):
    cmd = [
        exe_target, __file__,
        "--worker-mode",
        "--executor", mech,
        "--workers", str(workers),
        "--blocks", "32"
    ]

    proc = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    stdout, stderr = proc.communicate()

    if proc.returncode != 0:
        raise RuntimeError(f"Erro na execução do Worker (Código {proc.returncode}):\n{stderr}")

    tempo_exec, cpu_pct, ram_pct, ram_mb = 0.0, 0.0, 0.0, 0.0
    for line in stdout.splitlines():
        if line.startswith("RESULT:"):
            parts = line.replace("RESULT:", "").split(",")
            tempo_exec = float(parts[0])
            cpu_pct = float(parts[1])
            ram_pct = float(parts[2])
            ram_mb = float(parts[3])
            break

    return tempo_exec, cpu_pct, ram_pct, ram_mb


def run_benchmark_orchestrator():
    files = {
        "free-threaded": "fft_freethreaded.csv",
        "traditional": "fft_traditional.csv"
    }

    for impl, filename in files.items():
        if not os.path.exists(filename):
            with open(filename, mode='w', newline='') as f:
                writer = csv.writer(f)
                writer.writerow([
                    "implementacao", "mecanismo", "workers", 
                    "replicacao", "tempo_execucao_s", "cpu_media_porcentagem", "ram_media_porcentagem", "ram_mb"
                ])

    total_cenarios = len(experimentos)

    for idx, (impl, mech, workers) in enumerate(experimentos, 1):
        exe_target = ENV_FREETHREADED if impl == 'free-threaded' else ENV_TRADITIONAL
        csv_target = files[impl]

        print("\n" + "="*60)
        print(f"[{idx}/{total_cenarios}] Executando Cenário FFT: {impl}-{mech}-w{workers}")
        print("="*60, flush=True)

        try:
            with open(csv_target, mode='a', newline='') as f:
                writer = csv.writer(f)
                for rep in range(1, NUM_REPLICACOES + 1):
                    tempo, cpu_pct, ram_pct, ram_mb = executar_replica_orquestrada(exe_target, mech, workers)

                    writer.writerow([
                        impl, mech, workers, 
                        rep, 
                        f"{tempo:.6f}",
                        f"{cpu_pct:.2f}",
                        f"{ram_pct:.2f}",
                        f"{ram_mb:.2f}"
                    ])
                    f.flush()

                    print(f"  Réplica {rep}/{NUM_REPLICACOES} | Tempo: {tempo:.4f}s | CPU Média: {cpu_pct:.2f}% | RAM Média: {ram_pct:.2f}% | RAM (MB): {ram_mb:.2f}", flush=True)

        except KeyboardInterrupt:
            print("\nExecução interrompida pelo usuário.", flush=True)
            break
        except Exception as e:
            print(f"\nFalha no cenário {impl}-{mech}-w{workers}: {e}", flush=True)
            continue


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description="Iterative FFT Benchmark & Profiling")
    parser.add_argument('--worker-mode', action='store_true')
    parser.add_argument('--executor', choices=['thread', 'process'], required=False)
    parser.add_argument('--workers', type=int, required=False)
    parser.add_argument('--blocks', type=int, required=False)

    args = parser.parse_args()

    if args.worker_mode:
        run_single_fft_worker(args)
    else:
        import subprocess
        run_benchmark_orchestrator()