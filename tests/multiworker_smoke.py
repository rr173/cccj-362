"""Concurrent smoke against a real multi-worker uvicorn cluster."""
import concurrent.futures as cf
import hashlib
import sys

import httpx

BASE = "http://127.0.0.1:8765"


def sha(b):
    return hashlib.sha256(b).hexdigest()


def main():
    c = httpx.Client(base_url=BASE, timeout=30)
    assert c.get("/health").json() == {"status": "ok"}
    c.post("/api/dirs", json={"path": "share"})
    c.post("/api/files", json={"path": "share/f"})

    # 12 concurrent same-version writes: exactly one must win
    def write(i):
        body = f"writer-{i}-".encode() * 100
        r = c.put(
            "/api/content?path=share/f",
            content=body,
            headers={"X-Expected-Version": "1",
                     "X-Content-SHA256": sha(body)},
        )
        return r.status_code, r.text

    with cf.ThreadPoolExecutor(max_workers=12) as ex:
        results = list(ex.map(write, range(12)))
    ok = [r for r in results if r[0] == 200]
    conflicts = [r for r in results if r[0] == 409]
    assert len(ok) == 1, results
    assert len(conflicts) == 11, results
    assert c.get("/api/stat?path=share/f").json()["version"] == 2

    # hard link + handle survives across worker rotations (stateless workers)
    r = c.post("/api/links", json={"source": "share/f", "destination": "link-f"})
    assert r.status_code == 200
    h = c.post("/api/open", json={"path": "link-f"}).json()["handle"]

    # concurrent swaps across different workers
    c.post("/api/dirs", json={"path": "p"})
    c.post("/api/dirs", json={"path": "q"})
    for i in range(6):
        c.post("/api/files", json={"path": f"p/a{i}"})
        c.post("/api/files", json={"path": f"q/b{i}"})

    def do_swap(i):
        return c.post("/api/swap", json={"a": f"p/a{i}", "b": f"q/b{i}"}).status_code

    with cf.ThreadPoolExecutor(max_workers=6) as ex:
        swap_codes = list(ex.map(do_swap, range(6)))
    assert swap_codes == [200] * 6, swap_codes
    # no names missing, no temp names leaked
    p_names = {m["name"] for m in c.get("/api/ls?path=p").json()["members"]}
    q_names = {m["name"] for m in c.get("/api/ls?path=q").json()["members"]}
    assert p_names == {f"a{i}" for i in range(6)}
    assert q_names == {f"b{i}" for i in range(6)}

    # handle still bound to its object regardless of path/swap churn
    assert c.get(f"/api/handles/{h}").status_code == 200
    assert c.post(f"/api/handles/{h}/close").status_code == 200
    assert c.post(f"/api/handles/{h}/close").status_code == 200  # retry

    # checksum rejection does not change the file
    before = c.get("/api/stat?path=share/f").json()
    bad = c.put("/api/content?path=share/f", content=b"x",
                headers={"X-Expected-Version": "2",
                         "X-Content-SHA256": "00" * 32})
    assert bad.status_code == 422
    assert c.get("/api/stat?path=share/f").json() == before

    print("ALL MULTI-WORKER CHECKS PASSED")


if __name__ == "__main__":
    sys.exit(main())
