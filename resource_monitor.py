import multiprocessing as mp
import os
import time
from time import sleep
import psutil

class ExternalResourceMonitor(mp.Process):
    def __init__(self, target_pid: int, interval: float = 0.05):
        super().__init__()
        self.target_pid = target_pid
        self.interval = interval
        self.stop_event = mp.Event()
        self.cpu_samples = mp.Queue()
        self.ram_samples = mp.Queue()
        self.io_samples = mp.Queue()  # Nova fila para amostras de I/O em MB/s

    def run(self):
        monitor_pid = os.getpid()  # PID do próprio monitor para ignorar
        
        try:
            target_proc = psutil.Process(self.target_pid)
        except (psutil.NoSuchProcess, psutil.AccessDenied):
            return

        last_cpus = {}
        last_io_bytes = {}  # {pid: bytes_gravados_acumulados}

        # Primeira leitura de calibração
        try:
            p_times = target_proc.cpu_times()
            last_cpus[self.target_pid] = p_times.user + p_times.system
            
            p_io = target_proc.io_counters()
            # Focamos em write_bytes (pode somar read_bytes se também fizer leituras)
            last_io_bytes[self.target_pid] = p_io.write_bytes
        except Exception:
            pass

        last_time = time.time()

        while not self.stop_event.is_set():
            sleep(self.interval)
            
            try:
                now = time.time()
                dt = max(0.0001, now - last_time)

                current_cpus = {}
                current_io_bytes = {}
                
                cpu_time_total = 0.0
                ram_bytes_total = 0
                io_bytes_delta_total = 0

                if not target_proc.is_running():
                    break

                # -------------------------------------------------------------
                # 1. Medição do Processo Principal (Pai)
                # -------------------------------------------------------------
                # CPU
                p_times = target_proc.cpu_times()
                curr_cpu = p_times.user + p_times.system
                current_cpus[self.target_pid] = curr_cpu
                prev_cpu = last_cpus.get(self.target_pid, curr_cpu)
                cpu_time_total += max(0.0, curr_cpu - prev_cpu)

                # RAM
                ram_bytes_total += target_proc.memory_info().rss

                # I/O
                try:
                    p_io = target_proc.io_counters()
                    curr_io = p_io.write_bytes  # Acrescente p_io.read_bytes se necessário
                    current_io_bytes[self.target_pid] = curr_io
                    prev_io = last_io_bytes.get(self.target_pid, curr_io)
                    io_bytes_delta_total += max(0, curr_io - prev_io)
                except (psutil.NoSuchProcess, psutil.AccessDenied, AttributeError):
                    pass

                # -------------------------------------------------------------
                # 2. Medição dos Processos Filhos (multiprocessing)
                # -------------------------------------------------------------
                for child in target_proc.children(recursive=True):
                    try:
                        if child.pid == monitor_pid:
                            continue

                        if child.is_running():
                            c_pid = child.pid

                            # CPU do filho
                            c_times = child.cpu_times()
                            c_curr_cpu = c_times.user + c_times.system
                            current_cpus[c_pid] = c_curr_cpu
                            c_prev_cpu = last_cpus.get(c_pid, c_curr_cpu)
                            cpu_time_total += max(0.0, c_curr_cpu - c_prev_cpu)

                            # RAM do filho
                            ram_bytes_total += child.memory_info().rss

                            # I/O do filho
                            try:
                                c_io = child.io_counters()
                                c_curr_io = c_io.write_bytes
                                current_io_bytes[c_pid] = c_curr_io
                                c_prev_io = last_io_bytes.get(c_pid, c_curr_io)
                                io_bytes_delta_total += max(0, c_curr_io - c_prev_io)
                            except (AttributeError, psutil.AccessDenied):
                                pass

                    except (psutil.NoSuchProcess, psutil.AccessDenied):
                        continue

                # -------------------------------------------------------------
                # 3. Cálculo das Taxas do Intervalo
                # -------------------------------------------------------------
                cpu_pct = (cpu_time_total / dt) * 100.0
                ram_mb = ram_bytes_total / (1024 * 1024)
                
                # Taxa instantânea de escrita em MB/s
                io_mb_s = (io_bytes_delta_total / (1024 * 1024)) / dt

                self.cpu_samples.put(cpu_pct)
                self.ram_samples.put(ram_mb)
                self.io_samples.put(io_mb_s)

                last_cpus = current_cpus
                last_io_bytes = current_io_bytes
                last_time = now

            except Exception:
                break

    def stop(self):
        self.stop_event.set()