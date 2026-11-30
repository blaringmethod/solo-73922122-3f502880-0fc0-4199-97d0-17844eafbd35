#!/usr/bin/env python3
"""并发开单复现/验收脚本。

场景：屏面没有未结单时，N 个客户端在同一瞬间 POST /orders，期望
恰好 1 个 201、其余 409；随后核对 GET /orders 与 GET /screen，
确认没有半条、重复记录。

用法:
    python3 scripts/concurrency_check.py [BASE_URL] [N]

默认 BASE_URL=http://127.0.0.1:8000，N=8。需先手动登记屏面（或用 --register）。
返回码 0 表示通过，1 表示发现不一致。脚本可重复执行：每轮结束后会回报赢家
并复原屏面，下一轮从干净状态开始。
"""

import json
import sys
import threading
import urllib.error
import urllib.request

BASE = sys.argv[1] if len(sys.argv) > 1 else "http://127.0.0.1:8000"
N = int(sys.argv[2]) if len(sys.argv) > 2 else 8
W = H = 8


def call(method, path, body=None):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(
        BASE + path, data=data, headers={"Content-Type": "application/json"}, method=method
    )
    try:
        with urllib.request.urlopen(req, timeout=30) as resp:
            return resp.status, json.loads(resp.read().decode())
    except urllib.error.HTTPError as e:
        return e.code, json.loads(e.read().decode())


def bitmap(changes):
    b = [[0] * W for _ in range(H)]
    for r, c, v in changes:
        b[r][c] = v
    return b


def ensure_registered():
    status, body = call("GET", "/screen")
    if status == 200 and body.get("registered"):
        return
    status, body = call(
        "POST", "/screen/register", {"width": W, "height": H, "bitmap": bitmap([])}
    )
    if status not in (201, 409):
        raise SystemExit(f"登记失败: {status} {body}")


def fail(msg):
    print(f"FAIL: {msg}")
    raise SystemExit(1)


def main():
    ensure_registered()
    screen = call("GET", "/screen")[1]
    if screen.get("current_order_no"):
        fail(f"开跑前已有未结单 {screen['current_order_no']}，请先回报结单")

    # 制造一个确定的起点：屏面全 0。若当前不是全 0，先开单刷成全 0。
    if any(screen["possible"][r][c] != [0] for r in range(H) for c in range(W)):
        status, prep = call(
            "POST", "/orders", {"width": W, "height": H, "bitmap": bitmap([])}
        )
        if status != 201:
            fail(f"无法制造初始差异: {status} {prep}")
        status, _ = call(
            "POST", f"/orders/{prep['order_no']}/report",
            {"statuses": ["brushed"] * len(prep["rectangles"])},
        )
        if status != 200:
            fail(f"起点复位失败: {status}")

    target = bitmap([(0, 0, 1), (H - 1, W - 1, 1)])

    body = {"width": W, "height": H, "bitmap": target}
    barrier = threading.Barrier(N)
    results = []
    lock = threading.Lock()

    def client():
        barrier.wait()
        r = call("POST", "/orders", body)
        with lock:
            results.append(r)

    threads = [threading.Thread(target=client) for _ in range(N)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=60)

    codes = sorted(s for s, _ in results)
    created = [b for s, b in results if s == 201]
    conflicts = [b for s, b in results if s == 409]
    print(f"并发 {N} 个 POST /orders -> 状态码 {codes}")
    if len(created) != 1:
        fail(f"期望恰好 1 个 201，实际 {len(created)} 个: {codes}")
    if len(conflicts) != N - 1:
        fail(f"期望 {N - 1} 个 409，实际 {len(conflicts)} 个: {codes}")

    winner = created[0]
    orders = call("GET", "/orders")[1]
    screen = call("GET", "/screen")[1]

    open_orders = [o for o in orders if o["status"] == "open"]
    nos = [o["order_no"] for o in orders]
    if len(open_orders) != 1:
        fail(f"台账中未结单数量为 {len(open_orders)}，应为 1")
    if len(nos) != len(set(nos)):
        fail(f"单号重复: {nos}")
    if open_orders[0]["order_no"] != winner["order_no"]:
        fail("台账里的未结单不是赢家")
    if len(open_orders[0]["rectangles"]) != len(winner["rectangles"]):
        fail("rects 数量与响应不一致（可能写了一半）")
    if screen["current_order_no"] != winner["order_no"]:
        fail(f"屏面 current_order 为 {screen['current_order_no']}，应为 {winner['order_no']}")

    print(f"赢家 {winner['order_no']}，框数 {len(winner['rectangles'])}，"
          f"其余 {N - 1} 个请求均 409")
    print("台账/屏面一致：无半条、无重复记录")

    # 失败方仍可回报赢家，然后开下一单（把两角刷回 0 必然需要工作）
    status, reported = call(
        "POST", f"/orders/{winner['order_no']}/report",
        {"statuses": ["brushed"] * len(winner["rectangles"])},
    )
    if status != 200:
        fail(f"回报赢家失败: {status} {reported}")
    if call("GET", "/screen")[1]["current_order_no"] is not None:
        fail("回报后 current_order 未清空")

    status, nxt = call("POST", "/orders", {"width": W, "height": H, "bitmap": bitmap([])})
    if status != 201:
        fail(f"回报后开下一单失败: {status} {nxt}")
    print(f"回报赢家后可继续开下一单：{nxt['order_no']}")

    # 复原：结掉下一个单，屏面回到全 0，脚本可重复运行
    call(
        "POST", f"/orders/{nxt['order_no']}/report",
        {"statuses": ["brushed"] * len(nxt["rectangles"])},
    )
    print("PASS")


if __name__ == "__main__":
    main()
