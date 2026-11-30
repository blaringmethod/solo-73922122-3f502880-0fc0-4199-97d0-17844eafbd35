"""SQLite 连接与建表。"""

from __future__ import annotations

import os
import random
import sqlite3
import time
from contextlib import contextmanager
from typing import Iterator

DB_PATH = os.environ.get("EPD_DB_PATH", os.path.join(os.getcwd(), "epaper.db"))

# 写事务排队等待上限（毫秒）。并发开单时后到的事务先等待先到者提交，
# 再基于最新状态判定，从而稳定返回 409 而不是插入失败或留下重复数据。
BUSY_TIMEOUT_MS = int(os.environ.get("EPD_DB_BUSY_TIMEOUT_MS", "30000"))

# 数据库层的不变式（多进程兜底，进程内锁只能保护单进程）：
# - 同一时间最多一张未结单；
# - 同一工单内每个框位只能写入一次。
SCHEMA = """
CREATE TABLE IF NOT EXISTS screens (
    id               INTEGER PRIMARY KEY CHECK (id = 1),
    width            INTEGER NOT NULL,
    height           INTEGER NOT NULL,
    mask             BLOB    NOT NULL,          -- 每格 1 字节：bit0=可能为0, bit1=可能为1
    current_order_id INTEGER,
    created_at       TEXT    NOT NULL,
    updated_at       TEXT    NOT NULL,
    FOREIGN KEY (current_order_id) REFERENCES orders(id)
);

CREATE TABLE IF NOT EXISTS orders (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    order_no    TEXT    NOT NULL UNIQUE,
    width       INTEGER NOT NULL,
    height      INTEGER NOT NULL,
    target      BLOB    NOT NULL,               -- 目标图，每格 1 字节 0/1
    status      TEXT    NOT NULL DEFAULT 'open', -- open | reported
    created_at  TEXT    NOT NULL,
    reported_at TEXT
);

CREATE TABLE IF NOT EXISTS rects (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    order_id    INTEGER NOT NULL,
    frame_index INTEGER NOT NULL,               -- 0 或 1
    row         INTEGER NOT NULL,
    col         INTEGER NOT NULL,
    width       INTEGER NOT NULL,
    height      INTEGER NOT NULL,
    cells       BLOB    NOT NULL,               -- 扁平三元组 (r,c,value)*n
    FOREIGN KEY (order_id) REFERENCES orders(id)
);

CREATE TABLE IF NOT EXISTS reports (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    order_id    INTEGER NOT NULL UNIQUE,
    statuses    TEXT    NOT NULL,               -- JSON: 逐框 brushed/not_brushed/unknown
    created_at  TEXT    NOT NULL,
    FOREIGN KEY (order_id) REFERENCES orders(id)
);

-- orders.order_no 已在列定义上 UNIQUE；这里补索引便于按单号查
CREATE INDEX IF NOT EXISTS idx_orders_order_no ON orders(order_no);
CREATE INDEX IF NOT EXISTS idx_rects_order ON rects(order_id, frame_index);
-- 同一工单内每个框位只能有一条，杜绝并发下重复写框
CREATE UNIQUE INDEX IF NOT EXISTS idx_rects_frame ON rects(order_id, frame_index);

-- 数据库层兜底：全库至多一张 open 工单。
-- 用触发器而不是部分唯一索引，避免历史库若已存在多条 open 单时建索引失败、
-- 服务无法启动；触发器只约束之后的新写入，且同样抛 IntegrityError。
CREATE TRIGGER IF NOT EXISTS trg_orders_single_open_insert
BEFORE INSERT ON orders
WHEN NEW.status = 'open'
 AND EXISTS (SELECT 1 FROM orders WHERE status = 'open')
BEGIN
    SELECT RAISE(ABORT, '同一时间最多一张未结单');
END;

CREATE TRIGGER IF NOT EXISTS trg_orders_single_open_update
BEFORE UPDATE OF status ON orders
WHEN NEW.status = 'open' AND OLD.status <> 'open'
 AND EXISTS (SELECT 1 FROM orders WHERE status = 'open' AND id <> NEW.id)
BEGIN
    SELECT RAISE(ABORT, '同一时间最多一张未结单');
END;
"""


def _write_transaction(conn: sqlite3.Connection) -> None:
    """立即取写锁，避免「先读后写」时两个事务同时持有读取快照。"""
    if not conn.in_transaction:
        conn.execute("BEGIN IMMEDIATE")


def connect() -> sqlite3.Connection:
    os.makedirs(os.path.dirname(os.path.abspath(DB_PATH)), exist_ok=True)
    conn = sqlite3.connect(DB_PATH, timeout=BUSY_TIMEOUT_MS / 1000)
    conn.row_factory = sqlite3.Row
    conn.execute(f"PRAGMA busy_timeout = {BUSY_TIMEOUT_MS}")
    conn.execute("PRAGMA foreign_keys = ON")
    _ensure_wal(conn)
    return conn


def _ensure_wal(conn: sqlite3.Connection) -> None:
    """切换到 WAL。多个进程同时首次打开新库时，切换 journal_mode 会短暂互斥；
    busy_timeout 对这种情况不一定生效，故显式重试，避免启动即报 locked。"""
    deadline = time.monotonic() + BUSY_TIMEOUT_MS / 1000
    while True:
        try:
            mode = conn.execute("PRAGMA journal_mode = WAL").fetchone()[0]
            if str(mode).lower() == "wal":
                return
        except sqlite3.OperationalError as exc:
            # 只有「互斥」类错误可重试；其他错误（如目录不可写）直接抛出
            if "locked" not in str(exc).lower() or time.monotonic() >= deadline:
                raise
        if time.monotonic() >= deadline:
            raise sqlite3.OperationalError("切换 SQLite WAL 模式超时（数据库被占用）")
        time.sleep(0.02 + random.random() * 0.03)


@contextmanager
def session(write: bool = False) -> Iterator[sqlite3.Connection]:
    """连接上下文。write=True 时在事务开始即取得 SQLite 写锁（BEGIN IMMEDIATE），
    使「检查未结单 -> 插入工单」等读改写序列在多进程下串行化。

    所有调用方都在事务内取锁，不存在「先读后写」的窗口：
    后到的事务会等待先到者提交，再基于最新状态判定。
    """
    conn = connect()
    try:
        if write:
            _write_transaction(conn)
        yield conn
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def init_db() -> None:
    # executescript 会先提交挂起事务并自行控制事务边界，故不走 BEGIN IMMEDIATE；
    # 建表语句均为 IF NOT EXISTS，多次并发初始化是幂等的。
    with session() as conn:
        conn.executescript(SCHEMA)
