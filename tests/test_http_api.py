"""End-to-end HTTP API tests via FastAPI TestClient."""

import hashlib

import pytest


def hdr(data: bytes, version: int):
    return {
        "X-Content-SHA256": hashlib.sha256(data).hexdigest(),
        "X-Expected-Version": str(version),
    }


def test_full_workflow(client):
    assert client.get("/health").json() == {"status": "ok"}
    assert client.post("/api/dirs", json={"path": "proj"}).status_code == 200
    r = client.post("/api/files", json={"path": "proj/main.py"})
    assert r.status_code == 200
    assert r.json()["version"] == 1

    body = b"print('hi')\n" * 50
    r = client.put("/api/content?path=proj/main.py", content=body,
                   headers=hdr(body, 1))
    assert r.json() == {"version": 2}

    g = client.get("/api/content?path=proj/main.py")
    assert g.status_code == 200
    assert g.content == body
    assert g.headers["X-Version"] == "2"
    assert g.headers["X-Content-SHA256"] == hashlib.sha256(body).hexdigest()


def test_checksum_failure_returns_422_and_keeps_old(client):
    client.post("/api/files", json={"path": "f"})
    good = b"good-content"
    client.put("/api/content?path=f", content=good, headers=hdr(good, 1))
    bad = b"bad"
    r = client.put("/api/content?path=f", content=bad,
                   headers={**hdr(bad, 2), "X-Content-SHA256": "ab" * 32})
    assert r.status_code == 422
    assert r.json()["error"] == "checksum_mismatch"
    assert client.get("/api/content?path=f").content == good


def test_version_conflict_returns_409(client):
    client.post("/api/files", json={"path": "f"})
    client.put("/api/content?path=f", content=b"v2", headers=hdr(b"v2", 1))
    r = client.put("/api/content?path=f", content=b"late",
                   headers=hdr(b"late", 1))  # stale expected version
    assert r.status_code == 409
    assert r.json()["error"] == "version_conflict"


def test_missing_headers_rejected(client):
    client.post("/api/files", json={"path": "f"})
    r = client.put("/api/content?path=f", content=b"x")
    assert r.status_code == 400


def test_hardlink_move_swap_delete_over_http(client):
    client.post("/api/dirs", json={"path": "a"})
    client.post("/api/dirs", json={"path": "b"})
    client.post("/api/files", json={"path": "a/f"})
    assert client.post("/api/links",
                       json={"source": "a/f", "destination": "b/link"}).status_code == 200
    assert client.post("/api/move",
                       json={"source": "a/f", "destination": "a/moved"}).status_code == 200
    assert client.get("/api/stat?path=a/moved").status_code == 200
    assert client.get("/api/stat?path=a/f").status_code == 404

    moved_id = client.get("/api/stat?path=a/moved").json()["object_id"]
    link_id = client.get("/api/stat?path=b/link").json()["object_id"]
    r = client.post("/api/swap", json={"a": "a/moved", "b": "b/link"})
    assert r.status_code == 200
    # names exchanged: object that was at a/moved now answers at b/link's
    # former path name "b/link" -> after swap a/moved names link's object and
    # b/link names moved's object.
    assert client.get("/api/stat?path=a/moved").json()["object_id"] == link_id
    assert client.get("/api/stat?path=b/link").json()["object_id"] == moved_id
    # ancestor swap rejected
    client.post("/api/dirs", json={"path": "a/d"})
    r2 = client.post("/api/swap", json={"a": "a", "b": "a/d"})
    assert r2.status_code == 409
    assert r2.json()["error"] == "ancestor_relation"

    assert client.post("/api/delete", json={"path": "b/link"}).status_code == 200


def test_handle_lifecycle_over_http(client):
    client.post("/api/files", json={"path": "f"})
    h = client.post("/api/open", json={"path": "f"}).json()["handle"]
    body = b"through-handle"
    r = client.put(f"/api/handles/{h}/content", content=body, headers=hdr(body, 1))
    assert r.json() == {"version": 2}
    g = client.get(f"/api/handles/{h}/content")
    assert g.content == body and g.headers["X-Version"] == "2"
    # path name removed; handle still works
    client.post("/api/delete", json={"path": "f"})
    g2 = client.get(f"/api/handles/{h}/content")
    assert g2.status_code == 200 and g2.content == body
    assert client.post(f"/api/handles/{h}/close").status_code == 200
    assert client.post(f"/api/handles/{h}/close").status_code == 200  # retry
    assert client.get(f"/api/handles/{h}").status_code == 404


def test_unknown_handle_and_path(client):
    assert client.get("/api/handles/nope").status_code == 404
    assert client.get("/api/stat?path=nope").status_code == 404


def test_listing_returns_complete_direct_members(client):
    client.post("/api/dirs", json={"path": "d"})
    for n in ("m1", "m2", "m3"):
        client.post("/api/files", json={"path": f"d/{n}"})
    client.post("/api/dirs", json={"path": "d/sub"})
    members = client.get("/api/ls?path=d").json()["members"]
    assert [m["name"] for m in members] == ["m1", "m2", "m3", "sub"]
    # root listing
    root = client.get("/api/ls").json()
    assert root["members"][0]["name"] == "d"


def test_path_traversal_blocked(client):
    r = client.get("/api/stat?path=../etc/passwd")
    assert r.status_code == 400
