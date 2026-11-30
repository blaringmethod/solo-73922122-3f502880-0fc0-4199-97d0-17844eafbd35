"""多进程并发开单/回报的回归测试。

竞态场景：屏面没有未结单时，两个客户端同时 POST /orders。
期望：恰好一个 201，另一个稳定 409；数据库里只有一个未结单、
与其框数一致的 rects，且没有重复单号；失败方之后可以回报赢家并继续开单。

覆盖三层：
1) 业务层：两个独立进程（各自独立 SQLite 连接）同时调用 service.create_order；
2) HTTP 层：两个独立 uvicorn worker 进程共享同一 SQLite 文件，各起一个事件循环，
   由 Barrier 对齐后同时 POST /orders（所有子进程收到事件后自行正常退出，
   不依赖父进程发信号，缩进/受限环境也能跑）；
3) 数据库兜底：绕过服务层直接写坏数据也必须被约束拒绝。
"""

from __future__ import annotations

import asyncio
import json
import multiprocessing as mp
import os
import socket
import sqlite3
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.request

import pytest

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def _free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def _wait_healthy(base: str, timeout: float = 30.0) -> None:
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            with urllib.request.urlopen(base + "/health", timeout=1):
                return
        except Exception:
            time.sleep(0.1)
    raise AssertionError("uvicorn 未在超时内就绪")


def _post(base: str, path: str, body: dict) -> tuple[int, dict]:
    req = urllib.request.Request(
        base + path,
        data=json.dumps(body).encode(),
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=30) as resp:
            return resp.status, json.loads(resp.read().decode())
    except urllib.error.HTTPError as exc:
        return exc.code, json.loads(exc.read().decode())


def _get(base: str, path: str) -> dict:
    with urllib.request.urlopen(base + path, timeout=30) as resp:
        return json.loads(resp.read().decode())


def _target(width: int, height: int, value: int = 1) -> list[list[int]]:
    bmp = [[0] * width for _ in range(height)]
    bmp[0][0] = value
    bmp[height - 1][width - 1] = value
    return bmp


# ------------------------------------------------------------------ 业务层多进程
def _worker(db_path: str, barrier, q) -> None:
    # 子进程独立导入；必须在导入 app.db 之前指定数据库
    os.environ["EPD_DB_PATH"] = db_path
    sys.path.insert(0, REPO_ROOT)
    from app import service

    barrier.wait()
    try:
        body, created = service.create_order(4, 4, _target(4, 4))
        q.put(("created", body["order_no"], len(body["rectangles"]), created))
    except service.ServiceError as exc:
        q.put(("service_error", exc.status_code, exc.detail))
    except Exception as exc:  # noqa: BLE001 - 任何非预期异常都要暴露给主进程断言
        q.put(("exception", type(exc).__name__, str(exc)))


def test_two_processes_create_only_one_order():
    tmpdir = tempfile.mkdtemp(prefix="epd-concurrency-")
    db_path = os.path.join(tmpdir, "race.db")

    os.environ["EPD_DB_PATH"] = db_path
    from app import db as app_db

    app_db.DB_PATH = db_path
    app_db.init_db()
    from app import service

    service.register_screen(4, 4, [[0] * 4 for _ in range(4)])

    ctx = mp.get_context("fork")
    barrier = ctx.Barrier(2)
    q = ctx.Queue()
    procs = [ctx.Process(target=_worker, args=(db_path, barrier, q)) for _ in range(2)]
    for p in procs:
        p.start()
    for p in procs:
        p.join(timeout=60)
    assert all(p.exitcode == 0 for p in procs), [p.exitcode for p in procs]

    results = [q.get(timeout=10) for _ in range(2)]
    created = [r for r in results if r[0] == "created"]
    conflicts = [r for r in results if r[0] == "service_error"]
    assert len(created) == 1, results
    assert len(conflicts) == 1, results
    assert conflicts[0][1] == 409, conflicts
    winner_no, winner_frames = created[0][1], created[0][2]

    with app_db.session() as conn:
        orders = conn.execute("SELECT * FROM orders ORDER BY id").fetchall()
        open_orders = [o for o in orders if o["status"] == "open"]
        assert len(orders) == 1
        assert len(open_orders) == 1
        assert orders[0]["order_no"] == winner_no
        rects = conn.execute(
            "SELECT * FROM rects WHERE order_id = ?", (orders[0]["id"],)
        ).fetchall()
        assert len(rects) == winner_frames
        assert len({r["frame_index"] for r in rects}) == winner_frames
        screen = conn.execute("SELECT * FROM screens WHERE id = 1").fetchone()
        assert screen["current_order_id"] == orders[0]["id"]

    # 并发失败后：回报赢家，再开下一单（改成把两角刷回 0，必然需要工作），
    # 单号递增且不重复
    service.report_order(winner_no, ["brushed"] * winner_frames)
    body2, created2 = service.create_order(4, 4, _target(4, 4, value=0))
    assert created2 is True
    assert body2["order_no"] != winner_no
    assert body2["order_no"] == "WO-0002"

    with app_db.session() as conn:
        nos = [r["order_no"] for r in conn.execute("SELECT order_no FROM orders")]
        assert len(nos) == len(set(nos)) == 2


# ------------------------------------------------------------------ HTTP 多进程
# 每个 worker 是独立进程：各自一个 asyncio 事件循环 + 独立 SQLite 连接，
# 共享同一库文件。两个 worker 由 multiprocessing.Barrier 对齐后同时发起
# POST /orders；服务端在取得连接前就已完成响应接收，因此这里的并发度
# 由两个真实进程的真实 HTTP 请求给出，而不是单进程内的线程。
async def _async_post(base: str, path: str, body: dict) -> tuple[int, dict]:
    import httpx

    async with httpx.AsyncClient(base_url=base, timeout=30) as client:
        resp = await client.post(path, json=body)
        return resp.status_code, resp.json()


def _http_worker(base: str, barrier, q) -> None:
    # 只发并发请求，不负责关停服务：主进程会在完成后以事件通知
    barrier.wait()
    status, body = asyncio.run(
        _async_post(base, "/orders", {"width": 4, "height": 4, "bitmap": _target(4, 4)})
    )
    q.put((status, body))


def _serve_until(port: int, stop_evt, startup_q) -> None:
    # 在子进程内跑 uvicorn；收到 stop 事件后走 ASGI shutdown 正常退出
    import uvicorn

    config = uvicorn.Config(
        "app.main:app", host="127.0.0.1", port=port, log_level="warning"
    )
    server = uvicorn.Server(config)

    def _watch() -> None:
        if stop_evt.wait(120):
            server.should_exit = True

    threading.Thread(target=_watch, daemon=True).start()
    startup_q.put(True)
    server.run()


def test_http_two_processes_concurrent_posts_one_wins():
    tmpdir = tempfile.mkdtemp(prefix="epd-http-race-")
    db_path = os.path.join(tmpdir, "race.db")
    port_a, port_b = _free_port(), _free_port()
    base_a, base_b = f"http://127.0.0.1:{port_a}", f"http://127.0.0.1:{port_b}"
    os.environ["EPD_DB_PATH"] = db_path
    from app import db as app_db

    app_db.DB_PATH = db_path
    app_db.init_db()

    ctx = mp.get_context("fork")
    stop_evt = ctx.Event()
    startup_q = ctx.Queue()
    # 两个独立 uvicorn 进程、两个端口、同一个 SQLite 库文件：
    # 进程内 _lock 互不相通，只能靠数据库层 BEGIN IMMEDIATE + 唯一约束保证一致。
    servers = [
        ctx.Process(target=_serve_until, args=(p, stop_evt, startup_q))
        for p in (port_a, port_b)
    ]
    for s in servers:
        s.start()
    workers: list[mp.Process] = []
    try:
        assert startup_q.get(timeout=30) is True
        assert startup_q.get(timeout=30) is True
        _wait_healthy(base_a)
        _wait_healthy(base_b)

        status, screen = _post(
            base_a,
            "/screen/register",
            {"width": 4, "height": 4, "bitmap": [[0] * 4 for _ in range(4)]},
        )
        assert status == 201, screen

        barrier = ctx.Barrier(2)
        q = ctx.Queue()
        workers = [
            ctx.Process(target=_http_worker, args=(base, barrier, q))
            for base in (base_a, base_b)
        ]
        for p in workers:
            p.start()
        for p in workers:
            p.join(timeout=60)
        assert all(p.exitcode == 0 for p in workers), [p.exitcode for p in workers]

        results = [q.get(timeout=10) for _ in range(2)]
        codes = sorted(s for s, _ in results)
        assert codes == [201, 409], results
        winner = next(body for s, body in results if s == 201)
        loser = next(body for s, body in results if s == 409)
        assert "未结单" in loser["detail"]

        # 台账与屏面一致，没有重复或半条记录（从另一个进程读，确认已落库）
        orders = _get(base_b, "/orders")
        assert len(orders) == 1
        assert orders[0]["order_no"] == winner["order_no"]
        open_orders = [o for o in orders if o["status"] == "open"]
        assert len(open_orders) == 1
        assert len(open_orders[0]["rectangles"]) == len(winner["rectangles"])
        screen = _get(base_b, "/screen")
        assert screen["current_order_no"] == winner["order_no"]

        # 失败方仍可回报赢家，再开下一单（把两角刷回 0，必然需要工作）
        status, reported = _post(
            base_b,
            f"/orders/{winner['order_no']}/report",
            {"statuses": ["brushed"] * len(winner["rectangles"])},
        )
        assert status == 200, reported
        assert _get(base_a, "/screen")["current_order_no"] is None

        status, nxt = _post(
            base_a, "/orders", {"width": 4, "height": 4, "bitmap": _target(4, 4, value=0)}
        )
        assert status == 201, nxt
        assert nxt["order_no"] != winner["order_no"]
        orders = _get(base_a, "/orders")
        nos = [o["order_no"] for o in orders]
        assert len(nos) == len(set(nos)) == 2
    finally:
        stop_evt.set()
        for p in workers:
            if p.is_alive():
                p.join(timeout=15)
        for s in servers:
            s.join(timeout=30)


def _report_worker(db_path: str, order_no: str, n_frames: int, barrier, q) -> None:
    os.environ["EPD_DB_PATH"] = db_path
    sys.path.insert(0, REPO_ROOT)
    from app import service

    barrier.wait()
    try:
        body = service.report_order(order_no, ["unknown"] * n_frames)
        q.put(("reported", body["status"], body["report"]["statuses"]))
    except service.ServiceError as exc:
        q.put(("service_error", exc.status_code, exc.detail))
    except Exception as exc:  # noqa: BLE001
        q.put(("exception", type(exc).__name__, str(exc)))


def test_two_processes_report_same_order_only_once():
    """两个进程同时回报同一张未结单：只能有一次生效，另一次稳定 409。

    若没有 BEGIN IMMEDIATE，后到者会先看到 open 状态，随后 INSERT reports
    撞唯一约束并冒出未捕获的 IntegrityError（HTTP 500）；屏面也可能被重复记账。
    """
    tmpdir = tempfile.mkdtemp(prefix="epd-report-race-")
    db_path = os.path.join(tmpdir, "race.db")
    os.environ["EPD_DB_PATH"] = db_path
    from app import db as app_db

    app_db.DB_PATH = db_path
    app_db.init_db()
    from app import service

    service.register_screen(4, 4, [[0] * 4 for _ in range(4)])
    body, created = service.create_order(4, 4, _target(4, 4))
    assert created is True
    order_no = body["order_no"]
    n_frames = len(body["rectangles"])
    assert n_frames == 2

    ctx = mp.get_context("fork")
    barrier = ctx.Barrier(2)
    q = ctx.Queue()
    procs = [
        ctx.Process(target=_report_worker, args=(db_path, order_no, n_frames, barrier, q))
        for _ in range(2)
    ]
    for p in procs:
        p.start()
    for p in procs:
        p.join(timeout=60)
    assert all(p.exitcode == 0 for p in procs), [p.exitcode for p in procs]

    results = [q.get(timeout=10) for _ in range(2)]
    reported = [r for r in results if r[0] == "reported"]
    conflicts = [r for r in results if r[0] == "service_error"]
    assert len(reported) == 1, results
    assert len(conflicts) == 1 and conflicts[0][1] == 409, results
    assert not [r for r in results if r[0] == "exception"], results

    with app_db.session() as conn:
        order = conn.execute(
            "SELECT * FROM orders WHERE order_no = ?", (order_no,)
        ).fetchone()
        assert order["status"] == "reported"
        assert conn.execute(
            "SELECT COUNT(*) AS n FROM reports WHERE order_id = ?", (order["id"],)
        ).fetchone()["n"] == 1
        screen = conn.execute("SELECT * FROM screens WHERE id = 1").fetchone()
        assert screen["current_order_id"] is None
        # unknown：两个角格的可能值都应变 {0,1}，且只累积一次
        assert screen["mask"][0] == 3
        assert screen["mask"][3 * 4 + 3] == 3


# ------------------------------------------------------------------ 并发首次启动
def _init_worker(db_path: str, barrier, q) -> None:
    os.environ["EPD_DB_PATH"] = db_path
    sys.path.insert(0, REPO_ROOT)
    from app import db

    db.DB_PATH = db_path
    barrier.wait()
    try:
        db.init_db()
        q.put("ok")
    except Exception as exc:  # noqa: BLE001
        q.put(f"{type(exc).__name__}: {exc}")


def test_concurrent_first_start_does_not_lock():
    """多个进程同时首开新库：建表与 WAL 切换必须都能成功，不报 database is locked。"""
    db_path = os.path.join(tempfile.mkdtemp(prefix="epd-init-race-"), "init.db")
    n = 6
    ctx = mp.get_context("fork")
    barrier = ctx.Barrier(n)
    q = ctx.Queue()
    procs = [ctx.Process(target=_init_worker, args=(db_path, barrier, q)) for _ in range(n)]
    for p in procs:
        p.start()
    for p in procs:
        p.join(timeout=60)
    assert all(p.exitcode == 0 for p in procs), [p.exitcode for p in procs]
    results = [q.get(timeout=10) for _ in range(n)]
    assert results == ["ok"] * n, results


# ------------------------------------------------------------------ 数据库兜底
def test_db_rejects_second_open_order_even_without_service():
    tmpdir = tempfile.mkdtemp(prefix="epd-db-guard-")
    db_path = os.path.join(tmpdir, "guard.db")
    os.environ["EPD_DB_PATH"] = db_path
    from app import db as app_db

    old = app_db.DB_PATH
    app_db.DB_PATH = db_path
    try:
        app_db.init_db()
        with app_db.session(write=True) as conn:
            conn.execute(
                "INSERT INTO orders (order_no, width, height, target, status, created_at)"
                " VALUES ('WO-0001', 1, 1, ?, 'open', 't')",
                (b"\x00",),
            )
        with pytest.raises(sqlite3.IntegrityError):
            with app_db.session(write=True) as conn:
                conn.execute(
                    "INSERT INTO orders (order_no, width, height, target, status, created_at)"
                    " VALUES ('WO-0002', 1, 1, ?, 'open', 't')",
                    (b"\x00",),
                )
        # 重复单号被 orders.order_no 的 UNIQUE 拒绝（即使状态不同）
        with app_db.session(write=True) as conn:
            conn.execute("UPDATE orders SET status = 'reported' WHERE order_no = 'WO-0001'")
        with pytest.raises(sqlite3.IntegrityError):
            with app_db.session(write=True) as conn:
                conn.execute(
                    "INSERT INTO orders (order_no, width, height, target, status, created_at)"
                    " VALUES ('WO-0001', 1, 1, ?, 'reported', 't')",
                    (b"\x00",),
                )
        # 一旦存在一张 open 单，把历史已结单改回 open 也要被挡
        with app_db.session(write=True) as conn:
            conn.execute(
                "INSERT INTO orders (order_no, width, height, target, status, created_at)"
                " VALUES ('WO-0002', 1, 1, ?, 'open', 't')",
                (b"\x00",),
            )
        with pytest.raises(sqlite3.IntegrityError):
            with app_db.session(write=True) as conn:
                conn.execute("UPDATE orders SET status = 'open' WHERE order_no = 'WO-0001'")
        # 同一工单内重复框位同样被唯一索引拒绝
        with pytest.raises(sqlite3.IntegrityError):
            with app_db.session(write=True) as conn:
                conn.execute(
                    "INSERT INTO rects (order_id, frame_index, row, col, width, height, cells)"
                    " VALUES (2, 0, 0, 0, 1, 1, x'000000')"
                )
                conn.execute(
                    "INSERT INTO rects (order_id, frame_index, row, col, width, height, cells)"
                    " VALUES (2, 0, 0, 0, 1, 1, x'000000')"
                )
    finally:
        app_db.DB_PATH = old
