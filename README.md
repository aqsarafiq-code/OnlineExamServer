# Scalable Online-Exam Server (TCP Transport-Layer Design & Load Testing)

A modular, console-based Computer Networks project implementing a durable, fault-tolerant TCP Online-Exam Server in Python 3.10+, complete with:
- **V1 (`threaded`)**: Thread-per-connection server (`server_threaded.py`)
- **V3 (`async`)**: Event-driven `asyncio` server (`server_async.py`)
- **Length-prefixed TCP protocol** (`protocol.py`) handling partial reads/writes
- **SQLite WAL durable storage** (`store.py`) with `per_save` and `group_commit` flush policies
- **Session resume & sequence-number idempotency** (`session.py`)
- **NAT-aware limits & slow-client timeouts** (`limits.py`)
- **Load generator** (`loadgen/`) simulating 100 to 2,000+ students
- **Experiments E1–E8** (`experiments/`) with 5-repetition mean & 95% confidence intervals

---

## Project Structure

```text
OnlineExamServer/
├── main.py                  # Main CLI entry point (--mode threaded | async)
├── config.py                # Server, timeout, limit, and TCP tuning settings
├── protocol.py              # Length-prefixed JSON framing & TCP socket options
├── engine.py                # Shared application logic for both servers
├── server_threaded.py       # V1: Thread-per-connection server
├── server_async.py          # V3: Asyncio event-driven server
├── session.py               # Session tokens, authoritative timer, RESUME logic
├── store.py                 # SQLite WAL database with per_save & group_commit
├── limits.py                # Global bounds, NAT-aware IP & session token buckets
├── metrics.py               # Latency percentiles, Jain's fairness, CPU/RSS logging
├── client.py                # Single-student TCP client (interactive & --demo)
├── database/
│   └── exam.db              # Auto-created SQLite WAL database
├── loadgen/
│   ├── profiles.py          # Campus (50%), Hostel (30%), Mobile (20%) profiles
│   ├── simulator.py         # Async multi-client exam traffic simulator
│   └── runner.py            # CLI runner for 100-2000 simulated students
├── experiments/
│   ├── common.py            # Subprocess server manager, netstat/CI helpers
│   ├── e1_concurrency.py    # E1: Threaded vs Asyncio scalability
│   ├── e2_login_burst.py    # E2: Start-of-exam burst & listen() backlog
│   ├── e3_deadline_spike.py # E3: Deadline submit burst, flush & TCP_NODELAY
│   ├── e4_time_wait.py      # E4: TIME_WAIT accumulation & connection reuse
│   ├── e5_failure_recovery.py # E5: 5% disconnects & server crash/restart recovery
│   ├── e6_heterogeneous.py  # E6: Campus/Hostel/Mobile fairness & idle eviction
│   ├── e7_security_overload.py # E7: Slow-client eviction & NAT-aware limits
│   └── e8_tcp_tuning.py     # E8: TCP_NODELAY & SO_SNDBUF/SO_RCVBUF tuning
├── logs/                    # CSV and JSON experiment & server metric outputs
├── tests/
│   └── verify_all.py        # End-to-end automated verification suite
├── requirements.txt         # Standard library only (no external packages needed)
├── run_all.bat              # Windows batch script to run tests and E1-E8
└── README.md
```

---

## 1. Python Setup

1. Install **Python 3.10 or newer** from [python.org](https://www.python.org/downloads/windows/).
2. During installation, check **"Add Python to PATH"**.
3. Open **Windows Command Prompt (`cmd`)** and verify:
   ```cmd
   python --version
   ```
   You should see `Python 3.10.x`, `3.11.x`, or `3.12.x`.

---

## 2. Virtual Environment Setup

Open Command Prompt inside the project folder `OnlineExamServer`:

```cmd
cd d:\Online-Exam-Server\OnlineExamServer
python -m venv venv
venv\Scripts\activate
```

Your prompt will change to `(venv) d:\Online-Exam-Server\OnlineExamServer>`.

---

## 3. Dependency Installation

This project uses **Python standard library modules only** (`socket`, `asyncio`, `threading`, `sqlite3`, `ctypes`, etc.), so it works immediately offline. Run:

```cmd
pip install -r requirements.txt
```

---

## 4. Exact CMD Commands to Start Each Server

### Start V1: Thread-per-Connection Server
```cmd
python main.py --mode threaded --host 127.0.0.1 --port 9000
```

### Start V3: Asyncio Event-Driven Server (Recommended for high concurrency)
```cmd
python main.py --mode async --host 127.0.0.1 --port 9000
```

Optional tuning flags (identical for both modes):
```cmd
python main.py --mode async --port 9000 --backlog 512 --flush-policy group_commit --nodelay --keepalive
```

---

## 5. Exact Commands to Run One Client

Keep the server running in **Terminal 1**, open **Terminal 2** (`cd OnlineExamServer` and activate `venv`), and run:

### Option A: Automated Demo Flow (Great for Viva)
Runs `LOGIN -> GET_PAPER -> SAVE -> duplicate SAVE retry -> disconnect -> RESUME -> SAVE -> HEARTBEAT -> SUBMIT`:
```cmd
python client.py --host 127.0.0.1 --port 9000 --student S001 --demo
```

### Option B: Interactive Console Client
```cmd
python client.py --host 127.0.0.1 --port 9000 --student S001
```
Inside the interactive prompt, type commands one by one:
```text
login
paper
save Q1 B
retry
disconnect
resume
heartbeat
submit
quit
```

---

## 6. Exact Commands to Run 100 or More Simulated Clients

With a server running in **Terminal 1**, run the load generator in **Terminal 2**:

### 100 Students (Quick Test)
```cmd
python -m loadgen.runner --host 127.0.0.1 --port 9000 --clients 100 --login-burst 2 --saves 2 --save-interval 1 --submit-burst 1
```

### 500 Students
```cmd
python -m loadgen.runner --host 127.0.0.1 --port 9000 --clients 500 --login-burst 5 --saves 3 --save-interval 2 --submit-burst 2 --disconnect-prob 0.05
```

### 1,000 Students (Heterogeneous Campus/Hostel/Mobile Profiles)
```cmd
python -m loadgen.runner --host 127.0.0.1 --port 9000 --clients 1000 --login-burst 10 --saves 2 --save-interval 2 --submit-burst 3 --heterogeneous
```

### 2,000 Students (Full Scale Exam Simulation — use `--mode async` server)
```cmd
python -m loadgen.runner --host 127.0.0.1 --port 9000 --clients 2000 --login-burst 20 --saves 2 --save-interval 5 --submit-burst 5 --disconnect-prob 0.05
```
*(Tip: For a realistic 30-second auto-save interval, set `--save-interval 30`.)*

---

## 7. Exact Commands to Execute Experiments E1 through E8

Each experiment script **automatically starts and stops its own server instance(s)** on a free localhost port, so do **not** keep another server running on the same test if you want clean numbers.

### Run Everything at Once (Windows Batch File)
- **Fast demo run (all tests + E1–E8 in `--quick` mode):**
  ```cmd
  run_all.bat
  ```
- **Full methodology run (5 repetitions with 95% confidence intervals):**
  ```cmd
  run_all.bat full
  ```

### Run Individual Experiments

| Exp | Description | Quick Demo Command | Full 5-Repetition Command |
|-----|-------------|--------------------|---------------------------|
| **Verif** | Unit & integration check | `python tests\verify_all.py` | `python tests\verify_all.py` |
| **E1** | Concurrency comparison (V1 vs V3) | `python experiments\e1_concurrency.py --quick` | `python experiments\e1_concurrency.py --reps 5` |
| **E2** | Start-of-exam login burst | `python experiments\e2_login_burst.py --quick` | `python experiments\e2_login_burst.py --reps 5` |
| **E3** | Deadline submission spike | `python experiments\e3_deadline_spike.py --quick` | `python experiments\e3_deadline_spike.py --reps 5` |
| **E4** | TIME_WAIT & connection reuse | `python experiments\e4_time_wait.py --quick` | `python experiments\e4_time_wait.py --reps 5` |
| **E5** | Failure & crash recovery | `python experiments\e5_failure_recovery.py --quick` | `python experiments\e5_failure_recovery.py --reps 5` |
| **E6** | Heterogeneous clients & dead peer | `python experiments\e6_heterogeneous.py --quick` | `python experiments\e6_heterogeneous.py --reps 5` |
| **E7** | Security & overload (isolated lab) | `python experiments\e7_security_overload.py --quick` | `python experiments\e7_security_overload.py --reps 5` |
| **E8** | TCP tuning comparison | `python experiments\e8_tcp_tuning.py --quick` | `python experiments\e8_tcp_tuning.py --reps 5` |

---

## 8. How to Stop the Server

Press **`Ctrl + C`** (or **`Ctrl + Break`**) once in the Command Prompt running `main.py`.
The server performs a graceful shutdown:
1. Stops accepting new TCP connections.
2. Closes active client sockets.
3. Flushes the final metrics summary JSON to `logs/`.
4. Checkpoints the SQLite WAL file and closes `database\exam.db`.

---

## 9. Where to Find Logs, Results, and Database

- **Experiment Results (E1–E8):** `OnlineExamServer\logs\e1_*.csv`, `e1_*.json`, ..., `e8_*.csv`, `e8_*.json`
- **Load Generator Reports:** `OnlineExamServer\logs\loadgen_*.json`
- **Server Time-Series & Summaries:** `OnlineExamServer\logs\server_metrics_*.csv` and `server_summary_*.json`
- **SQLite Database:** `OnlineExamServer\database\exam.db` (auto-created on first server start)

To inspect saved answers directly in Command Prompt using Python:
```cmd
python -c "import sqlite3; c=sqlite3.connect('database/exam.db'); print(c.execute('SELECT * FROM answers LIMIT 20').fetchall())"
```

---

## 10. Common Errors and Solutions

1. **`WinError 10048: Only one usage of each socket address is normally permitted`**
   - **Cause:** Another server is already listening on port `9000`.
   - **Fix:** Stop the previous server (`Ctrl + C`) or pass `--port 9001`.

2. **`WinError 10055: An operation on a socket could not be performed because the system lacked sufficient buffer space` or ephemeral port exhaustion in E4**
   - **Cause:** Opening thousands of short-lived (`per_request`) connections leaves sockets in `TIME_WAIT` (~120s on Windows), exhausting ephemeral ports (`49152–65535`).
   - **Fix:** Use persistent connections (default) instead of per-request connections, wait 60–120s between high-churn runs, or reduce client count in `--quick` mode.

3. **`python` is not recognized as an internal or external command**
   - **Fix:** Reinstall Python with **"Add Python to PATH"** checked, or run using `py main.py ...`.

4. **`ModuleNotFoundError: No module named 'protocol'`**
   - **Fix:** Always `cd` into `d:\Online-Exam-Server\OnlineExamServer` before running commands.

5. **Windows Firewall prompt when starting `main.py`**
   - **Fix:** Since `--host 127.0.0.1` binds only to loopback, click **Allow** or keep `127.0.0.1` for local tests.

---

## Windows vs Linux Measurement Notes (For Your Viva & Report)

| Metric / Mechanism | Windows Implementation in This Project | Linux-Only Equivalent (Optional Lab) |
|--------------------|----------------------------------------|--------------------------------------|
| Socket states (`TIME_WAIT`, `ESTABLISHED`) | `netstat -ano -p TCP` | `ss -s`, `ss -tan`, `/proc/net/sockstat` |
| Per-connection RTT, `cwnd`, retransmits | Measured at app layer + software-emulated in `loadgen/profiles.py` | `ss -ti` + `tcpdump` / Wireshark |
| Listen/SYN queue overflows | `listen(backlog)` applied; Windows manages internal queues | `net.core.somaxconn`, `net.ipv4.tcp_max_syn_backlog`, `nstat -az TcpExtListenOverflows` |
| Packet delay, jitter, and loss | Software emulation in `loadgen/profiles.py` | Mininet / Docker with `tc qdisc netem` & `tbf` |
| SYN flood & SYN cookies | Isolated localhost slow-client + NAT limit tests (`e7`) | Isolated Linux lab with `net.ipv4.tcp_syncookies=1` |
| TCP congestion control | OS default (CUBIC on Win 11) + `TCP_NODELAY` & `SO_SNDBUF`/`SO_RCVBUF` | `sysctl net.ipv4.tcp_congestion_control=bbr` vs `cubic` |
| Open file descriptors / memory | Win32 `GetProcessMemoryInfo` (RSS MB) + `threading.active_count()` | `/proc/<pid>/fd`, `ulimit -n`, `pidstat` |

---

## Quick Viva Cheat Sheet (Design Decisions)

1. **Why 4-byte length-prefixed framing?** TCP is a byte stream, not message-oriented; partial `recv()` calls can split JSON frames. Reading exact 4-byte `!I` length first prevents framing errors.
2. **Why `asyncio` (V3) over thread-per-connection (V1) at 2,000 students?** Each Python thread consumes stack memory (~1–8 MB virtual/committed) and context-switching overhead; `asyncio` multiplexes 2,000 sockets in one event loop while offloading SQLite writes to a small worker pool.
3. **Why ACK only after SQLite commit?** Ensures zero lost acknowledged answers even if the server crashes (`E5`). `group_commit` batches multiple concurrent `COMMIT`s into one `fsync` to cut deadline-spike latency without sacrificing durability.
4. **Why sequence numbers + `processed_requests` table?** Retries after a lost ACK (or reconnect + `RESUME`) never create duplicate rows or overwrite newer answers (`F4`).
5. **Why per-session limits + looser per-IP limits?** Campus labs sit behind a single shared NAT IP (`2.4`). A strict per-IP limit locks out legitimate students (`E7`), whereas per-session token buckets isolate abusive clients.
6. **Who should close the TCP connection?** Clients close gracefully after exam completion so `TIME_WAIT` state stays distributed on student devices rather than exhausting sockets/ports on the exam server (`E4`).
