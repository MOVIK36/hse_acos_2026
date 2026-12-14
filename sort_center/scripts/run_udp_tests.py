#!/usr/bin/env python3
import re
import select
import signal
import socket
import subprocess
import sys
import time
from contextlib import contextmanager
from pathlib import Path
from tempfile import TemporaryDirectory

ROOT = Path(__file__).resolve().parents[1]
BIN = Path(sys.argv[1]).resolve() if len(sys.argv) > 1 else ROOT
IP = "127.0.0.1"

if not __debug__:
    sys.exit("Запустите тесты без -O, иначе assert не сработает")


def wait_for(path, text, count=1):
    end = time.monotonic() + 6
    while time.monotonic() < end:
        if path.exists() and path.read_bytes().count(text.encode()) >= count:
            return
        time.sleep(0.01)
    raise AssertionError(f"В {path.name} нет записи {text}")


def check_parcels(log, count):
    routes = {i: [] for i in range(1, count + 1)}
    for event, parcel in re.findall(r"\[TICK \d+\] \[(\w+) *\].*?#(\d+)", log):
        if not event.endswith("_STALL"):
            routes[int(parcel)].append(event)

    scanners = {}
    for scanner, parcel in re.findall(r"SCAN_START.*?Сканер (\d+).*?#(\d+)", log):
        assert scanners.setdefault(parcel, scanner) == scanner

    limit = int(re.search(r"повторов до (\d+)", log)[1])
    for parcel, route in routes.items():
        retries = route.count("SCAN_RETRY")
        assert retries <= limit
        expected = ["PARCEL_ARRIVAL", "PARCEL_START", "INPUT_ENQUEUE"]
        expected += ["SCAN_START", "SCAN_FINISH", "SCAN_RETRY"] * retries
        expected += ["SCAN_START", "SCAN_FINISH"]
        if "MANUAL_REJECT" in route:
            assert retries == limit
            expected.append("MANUAL_REJECT")
        else:
            expected += ["SCAN_SUCCESS", "SCAN_TRANSFER", "SORT_START", "SORT_DISPATCH", "OUTPUT_DELIVERED"]
        assert route == expected + ["PARCEL_END"], (parcel, route)

    arrivals = dict(re.findall(r"PARCEL_ARRIVAL.*?#(\d+).*?направление (\d+)", log))
    for parcel, target in re.findall(r"SCAN_SUCCESS.*?#(\d+): определено направление (\d+)", log):
        assert arrivals[parcel] == target
    sent = re.findall(r"SORT_DISPATCH.*?#(\d+): на конвейер (\d+)", log)
    delivered = re.findall(r"OUTPUT_DELIVERED.*?#(\d+): выход (\d+)", log)
    # В пределах одной ленты посылки приходят на выход в порядке отправки
    assert len(sent) == len(delivered) == log.count("[OUTPUT_DELIVERED")
    for target in set(arrivals.values()):
        assert [p for p, d in sent if d == target] == [p for p, d in delivered if d == target]
    for parcel, target in delivered:
        assert arrivals[parcel] == target
    for used, capacity in re.findall(r"\((\d+)/(\d+)\)", log):
        assert int(used) <= int(capacity)
    assert "ЗАВЕРШЕНО УСПЕШНО" in log and "Незавершённых посылок: 0" in log


@contextmanager
def run(name, options, count=None, bind=IP):
    with TemporaryDirectory() as temp:
        path = Path(temp)
        with socket.socket(type=socket.SOCK_DGRAM) as sock:
            sock.bind((bind, 0))
            port = sock.getsockname()[1]
        processes = []

        def start(role, output, *args, via=port, expected=0, ip=IP):
            cmd = [BIN / ("sort_" + role), "--udp", ip, str(via), *map(str, args)]
            with (path / output).open("wb") as file:
                proc = subprocess.Popen(cmd, cwd=ROOT, stdout=file)
            processes.append((proc, expected))
            return proc

        try:
            server = start("center", "server", *options.split(), "-q", "-L", path / "log", ip=bind)
            wait_for(path / "log", "[SIM_START")
            yield path, start, server, port
            for proc, expected in processes:
                assert proc.wait(timeout=25) == expected, proc.args
            log = (path / "log").read_text()
            for observer in path.glob("observer*"):
                assert observer.read_bytes() == (path / "log").read_bytes(), observer.name
            if count is not None:
                check_parcels(log, count)
            else:
                assert "ПРЕРВАНО ПО ЗАПРОСУ" in log
            session = re.search(r"сессия: (\w+)", log)[1]
            assert not Path("/dev/shm/sc_" + session).exists()
            assert not list(Path("/dev/shm").glob(f"sem.sc_{session}_s*"))
            print(f"udp/{name}: OK", flush=True)
        finally:
            for proc, _ in processes:
                if proc.poll() is None:
                    proc.terminate()
            for proc, _ in processes:
                try:
                    proc.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait()


def finite(name, count, lines, options, observers=1, events=()):
    with run(name, f"{options} -D 0 -l {lines}", count) as (path, start, server, port):
        for i in range(observers):
            start("observer", f"observer{i}")
            wait_for(path / f"observer{i}", "[SIM_START")
        for line in range(1, lines + 1):
            start("source", f"source{line}", line)
        assert server.wait(timeout=25) == 0
        log = (path / "log").read_text()
        for event in events:
            assert event in log, event
        arrived = re.findall(r"PARCEL_ARRIVAL.*?#(\d+): линия (\d+), направление (\d+)", log)
        accepted = []
        for source in path.glob("source*"):
            for line, parcel, target in re.findall(r"Линия (\d+): .*?#(\d+), направление (\d+)", source.read_text()):
                accepted.append((parcel, line, target))
        assert len(accepted) == count and sorted(accepted) == sorted(arrived)


def reconnect():
    with run("reconnect", "-u -D 15 -l 2 -e 0") as (path, start, server, port):
        first = start("observer", "first")
        start("observer", "observer2")
        one = start("source", "one", 1)
        start("source", "two", 2)
        wait_for(path / "first", "[OUTPUT_DELIVERED")
        wait_for(path / "observer2", "[OUTPUT_DELIVERED")
        first.send_signal(signal.SIGINT)
        one.terminate()
        assert first.wait(timeout=3) == one.wait(timeout=3) == 0
        wait_for(path / "log", "[SOURCE_DISCONNECT")
        before = (path / "two").read_bytes().count(b"#")
        wait_for(path / "two", "#", before + 2)
        start("observer", "observer3")
        wait_for(path / "observer3", "[SOURCE_DISCONNECT")
        start("source", "again", 1)
        wait_for(path / "again", "#")
        server.send_signal(signal.SIGINT)


def lost_source():
    with run("lost_source", "-n 12 -l 1 -D 40 -e 0", 12) as (path, start, server, port):
        start("observer", "observer")
        one = start("source", "one", 1, expected=-signal.SIGKILL)
        wait_for(path / "one", "#")
        one.kill()
        assert one.wait(timeout=3) == -signal.SIGKILL
        start("source", "again", 1)
        wait_for(path / "again", "#")
        wait_for(path / "observer", "тайм-аут")


def waiting_for_line():
    with run("waiting_for_line", "-l 2 -n 10 -D 1") as (path, start, server, port):
        start("observer", "observer")
        start("source", "one", 1)
        wait_for(path / "observer", "[SOURCE_CONNECT")
        time.sleep(0.1)
        server.terminate()
        wait_for(path / "observer", "Прибыло посылок: 0")
        assert "[PARCEL_ARRIVAL" not in (path / "log").read_text()


def long_pause():
    with run("long_pause", "-u -D 60000 -l 2") as (path, start, server, port):
        for i in (1, 2):
            start("source", f"source{i}", i)
            start("observer", f"observer{i}")
        wait_for(path / "log", "[SOURCE_CONNECT", 2)
        wait_for(path / "log", "[WATCH_START", 2)
        time.sleep(2.3)
        assert "тайм-аут" not in (path / "log").read_text()
        server.terminate()


def several_addresses():
    with run("addresses", "-n 8 -l 2 -D 2", 8, bind="0.0.0.0") as (path, start, server, port):
        for i in (1, 2):
            start("observer", f"observer{i}", ip=f"127.0.0.{i}")
            wait_for(path / f"observer{i}", "[SIM_START")
        for i in (1, 2):
            start("source", f"source{i}", i, ip=f"127.0.0.{i}")


def repeated_request():
    with run("repeated_request", "-n 2 -l 1 -d 2 -D 2", 2) as (path, start, server, port):
        with socket.socket(type=socket.SOCK_DGRAM) as sock:
            sock.settimeout(2)
            sock.connect((IP, port))

            def ask(command):
                sock.send(command.encode())
                return sock.recv(1200).decode()

            token = ask("SOURCE 1").split()[1]
            assert ask(f"ADD {token} 1 1") == f"ACCEPT {token} 1 1"
            assert ask(f"ADD {token} 1 2").startswith("ERROR")
            assert ask(f"ADD {token} 1 1") == f"ACCEPT {token} 1 1"
            assert ask("SOURCE 1") == "BUSY"
            assert ask(f"ADD {token} 2 2") == f"ACCEPT {token} 2 2"
            sock.send(f"BYE {token}".encode())


def bad_requests():
    with run("bad_requests", "-n 1 -l 1 -d 1 -D 1", 1) as (path, start, server, port):
        with socket.socket(type=socket.SOCK_DGRAM) as a, socket.socket(type=socket.SOCK_DGRAM) as b:
            def ask(sock, command):
                sock.settimeout(2)
                sock.sendto(command.encode(), (IP, port))
                return sock.recv(1200).decode()

            for command in ("SOURCE -1", "SOURCE 2", "WATCH 0", "ADD 1 1 1", "SOURCE 1x"):
                assert ask(a, command).startswith("ERROR")
            ready = ask(a, "SOURCE 1")
            assert ready == ask(a, "SOURCE 1")
            token = ready.split()[1]
            assert ask(b, "SOURCE 1") == "BUSY"
            assert ask(b, f"ADD {token} 1 1").startswith("ERROR")
            for args in ("0 1", "2 1", "1 2", "1 1 1", "4294967296 1"):
                assert ask(a, f"ADD {token} {args}").startswith("ERROR")
            a.sendto(f"BYE {token}".encode(), (IP, port))
            wait_for(path / "log", "[SOURCE_DISCONNECT")
            new_token = ask(a, "SOURCE 1").split()[1]
            assert new_token != token
            assert ask(a, f"ADD {token} 1 1").startswith("ERROR")
            a.sendto(f"BYE {new_token}".encode(), (IP, port))
        start("source", "source", 1)


def lost_ready():
    with run("lost_ready", "-u") as (path, start, server, port):
        with socket.socket(type=socket.SOCK_DGRAM) as sock:
            sock.settimeout(2)
            sock.connect((IP, port))
            sock.send(b"WATCH")
            ready = sock.recv(1200)
            server.terminate()
            wait_for(path / "log", "Незавершённых посылок")
            # Повторный WATCH после остановки, как при потере первого READY
            sock.send(b"WATCH")
            assert sock.recv(1200) == ready
            token = ready.split()[1].decode()
            with (path / "observer").open("wb") as file:
                while True:
                    sock.send(f"READ {token} {file.tell()}".encode())
                    reply = sock.recv(1200)
                    if reply == f"DONE {token}".encode():
                        break
                    header, data = reply.split(b"\n", 1)
                    assert header.decode() == f"DATA {token} {file.tell()}"
                    file.write(data)
            sock.send(f"BYE {token}".encode())


def packet_loss():
    # У каждого клиента свой промежуточный UDP-сокет
    with run("packet_loss", "-n 4 -l 1 -D 5 -e 0", 4) as (path, start, server, port):
        with socket.socket(type=socket.SOCK_DGRAM) as source, socket.socket(type=socket.SOCK_DGRAM) as watch:
            for sock in (source, watch):
                sock.bind((IP, 0))
            start("observer", "observer", via=watch.getsockname()[1])
            start("source", "source", 1, via=source.getsockname()[1])
            clients = {}
            drop = {b"READY", b"DATA", b"ADD", b"ACCEPT", b"DONE"}
            end = time.monotonic() + 10
            while server.poll() is None and time.monotonic() < end:
                for sock in select.select([source, watch], [], [], 0.1)[0]:
                    data, addr = sock.recvfrom(2048)
                    if addr == (IP, port):
                        target = clients[sock]
                    else:
                        clients[sock] = addr
                        target = (IP, port)
                    command = data.split()[0]
                    # Теряем именно подтверждение последней посылки
                    if (command in drop and (command != b"ACCEPT" or data.endswith(b" 4 4"))
                            and (command != b"READY" or sock == source)):
                        drop.remove(command)
                        continue
                    sock.sendto(data, target)
                    if command == b"DATA" or (command == b"ADD" and data.split()[2] == b"2"):
                        sock.sendto(data, target)
            assert not drop, drop
            assert re.findall(r"#(\d+)", (path / "source").read_text()) == ["001", "002", "003", "004"]


finite("normal", 25, 2, "-c data/normal.conf", observers=0)
finite("demo", 24, 2, "-c data/udp_demo.conf", observers=2)
finite("bottleneck", 30, 3, "-c data/bottleneck.conf")
finite("high_error", 35, 2, "-c data/high_error.conf --mode named")
finite("small_output", 12, 2, "-c data/small_buffers.conf -e 0 --output-interval 100",
       events=("[OUTPUT_STALL", "Доставлено в накопители: 12"))
finite("small_manual", 12, 2, "-c data/small_buffers.conf -e 100 -r 0 --manual-interval 100",
       events=("[MANUAL_STALL", "Повторных сканирований: 0"))
finite("retry_limit", 6, 2, "-n 6 -e 100 -r 2", events=("Повторных сканирований: 12",))
finite("one_cell", 16, 2, "-n 16 -e 0 -d 1 --conveyor-length 1")
finite("fast_conveyor", 4, 1, "-n 4 -e 0 -d 6 --conveyor-length 10000 --conveyor-speed 10000")
finite("stride", 24, 2, "-c data/small_buffers.conf -n 24 -e 0 --conveyor-length 7 --conveyor-speed 3")
finite("reuse", 300, 2, "-n 300 -e 35")
with run("empty", "-n 0", 0):
    pass
reconnect()
lost_source()
waiting_for_line()
long_pause()
several_addresses()
repeated_request()
bad_requests()
lost_ready()
packet_loss()
