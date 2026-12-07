"""数据面：batch-upload / find-missing / checkpoint-blobs / blob-status / codebase-retrieval。"""

import re

import pytest

from conftest import blob_name, uniq


def post(client, auth, path, body):
    return client.post(path, json=body, headers=auth)


def detail_text(r):
    d = r.json()["detail"]
    return d if isinstance(d, str) else str(d)


# ---------------------------------------------------------------- batch-upload


def test_batch_upload_blob_names_are_sha256(upload):
    tag = uniq()
    files = [(f"a/{tag}.py", f"def f():\n    return '{tag}'\n"), (f"b/{tag}.txt", "hello " + tag)]
    names = upload(files)
    assert names == [blob_name(p, c) for p, c in files]
    assert all(re.fullmatch(r"[0-9a-f]{64}", n) for n in names)


def test_batch_upload_idempotent(upload):
    files = [(f"idem/{uniq()}.py", "x = 1\n")]
    assert upload(files) == upload(files)


def test_batch_upload_empty_list(client, auth):
    r = post(client, auth, "/batch-upload", {"blobs": []})
    assert r.status_code == 200
    assert r.json() == {"blob_names": []}


def test_batch_upload_empty_path_is_422(client, auth):
    r = post(client, auth, "/batch-upload", {"blobs": [{"path": "", "content": "x"}]})
    assert r.status_code == 422


def test_batch_upload_missing_content_is_422(client, auth):
    r = post(client, auth, "/batch-upload", {"blobs": [{"path": "a.py"}]})
    assert r.status_code == 422


def test_batch_upload_null_checkpoint_id_ok(client, auth):
    r = post(client, auth, "/batch-upload", {"blobs": [], "checkpoint_id": None})
    assert r.status_code == 200


def test_batch_upload_extra_fields_ignored(client, auth):
    tag = uniq()
    r = post(client, auth, "/batch-upload", {
        "blobs": [{"path": f"x/{tag}.py", "content": "y = 2\n", "extra": 1}],
        "unknown_top": {"a": 1},
    })
    assert r.status_code == 200
    assert r.json()["blob_names"] == [blob_name(f"x/{tag}.py", "y = 2\n")]


def test_batch_upload_unicode(upload):
    tag = uniq()
    files = [(f"中文/{tag}.py", f"# 注释：你好，世界 🚀 {tag}\ndef 函数():\n    return 'é'\n")]
    assert upload(files) == [blob_name(*files[0])]


def test_batch_upload_invalid_checkpoint_token_400(client, auth):
    r = post(client, auth, "/batch-upload", {"blobs": [], "checkpoint_id": "not-a-token"})
    assert r.status_code == 400
    assert "INVALID_CHECKPOINT_TOKEN" in detail_text(r)


def test_batch_upload_unknown_checkpoint_404(client, auth):
    r = post(client, auth, "/batch-upload", {"blobs": [], "checkpoint_id": "zzzz-nonexistent:3"})
    assert r.status_code in (400, 404)
    if r.status_code == 404:
        assert "NEEDS_RESET" in detail_text(r)


# ---------------------------------------------------------------- find-missing


def test_find_missing_shape_and_unknown(client, auth, upload):
    tag = uniq()
    known = upload([(f"fm/{tag}.py", "a = 1\n")])[0]
    unknown = "0" * 64
    r = post(client, auth, "/find-missing", {"mem_object_names": [known, unknown]})
    assert r.status_code == 200
    body = r.json()
    assert set(body) >= {"unknown_memory_names", "nonindexed_blob_names"}
    assert unknown in body["unknown_memory_names"]
    assert known not in body["unknown_memory_names"]
    # 已知但尚未索引完成的 blob 只可能出现在 nonindexed（异步索引，不强断言其是否在内）
    assert unknown not in body["nonindexed_blob_names"]


def test_find_missing_empty(client, auth):
    r = post(client, auth, "/find-missing", {"mem_object_names": []})
    assert r.json() == {"unknown_memory_names": [], "nonindexed_blob_names": []}


def test_find_missing_default_body(client, auth):
    r = post(client, auth, "/find-missing", {})
    assert r.status_code == 200


# ---------------------------------------------------------------- checkpoint


def test_checkpoint_token_format_and_increment(checkpoint, upload):
    tag = uniq()
    b1 = upload([(f"cp/{tag}1.py", "a = 1\n")])
    b2 = upload([(f"cp/{tag}2.py", "b = 2\n")])
    t1 = checkpoint(added=b1)
    m = re.fullmatch(r"(.+):(\d+)", t1)
    assert m, t1
    t2 = checkpoint(added=b2, checkpoint_id=t1)
    m2 = re.fullmatch(r"(.+):(\d+)", t2)
    assert m2, t2
    assert m2.group(1) == m.group(1), "同一 chain 的 id 部分应保持不变"
    assert int(m2.group(2)) == int(m.group(2)) + 1


def test_checkpoint_new_chain_each_time(checkpoint, upload):
    b = upload([(f"cp/{uniq()}.py", "a = 1\n")])
    assert checkpoint(added=b) != checkpoint(added=b)


def test_checkpoint_deleted_blobs_accepted(checkpoint, upload):
    tag = uniq()
    b = upload([(f"cp/{tag}a.py", "a = 1\n"), (f"cp/{tag}b.py", "b = 1\n")])
    t1 = checkpoint(added=b)
    t2 = checkpoint(deleted=[b[0]], checkpoint_id=t1)
    assert t2 != t1


def test_checkpoint_null_fields_normalized(client, auth, upload):
    b = upload([(f"cp/{uniq()}.py", "a = 1\n")])
    r = post(client, auth, "/checkpoint-blobs", {
        "blobs": {"checkpoint_id": None, "added_blobs": b, "deleted_blobs": None}
    })
    assert r.status_code == 200
    r = post(client, auth, "/checkpoint-blobs", {
        "blobs": {"checkpoint_id": None, "added_blobs": None, "deleted_blobs": None}
    })
    assert r.status_code == 200
    assert "new_checkpoint_id" in r.json()


def test_checkpoint_extra_fields_ignored(client, auth):
    r = post(client, auth, "/checkpoint-blobs", {"blobs": {"added_blobs": [], "zzz": 1}, "other": 2})
    assert r.status_code == 200


@pytest.mark.parametrize("token", ["garbage", "abc:", ":3", "abc:xyz", "no-colon-here"])
def test_checkpoint_invalid_token_400(client, auth, token):
    r = post(client, auth, "/checkpoint-blobs", {"blobs": {"checkpoint_id": token}})
    assert r.status_code == 400
    assert "INVALID_CHECKPOINT_TOKEN" in detail_text(r)


def test_checkpoint_nonexistent_token_404(client, auth):
    r = post(client, auth, "/checkpoint-blobs", {"blobs": {"checkpoint_id": f"{uniq()}:7"}})
    assert r.status_code == 404
    assert "NEEDS_RESET" in detail_text(r)


# ---------------------------------------------------------------- blob-status


def test_blob_status_shape(client, auth, upload):
    b = upload([(f"bs/{uniq()}.py", "a = 1\n")])
    r = post(client, auth, "/agents/blob-status", {"blobs": {"added_blobs": b + ["f" * 64]}})
    assert r.status_code == 200
    body = r.json()
    assert "f" * 64 in body["unknown_blob_names"]
    assert b[0] not in body["unknown_blob_names"]
    assert isinstance(body["nonindexed_blob_names"], list)
    assert body["checkpoint_not_found"] is False


@pytest.mark.parametrize("token", ["garbage", f"{'a' * 32}:99"])
def test_blob_status_bad_checkpoint_not_error(client, auth, token):
    r = post(client, auth, "/agents/blob-status", {"blobs": {"checkpoint_id": token, "added_blobs": []}})
    assert r.status_code == 200
    assert r.json()["checkpoint_not_found"] is True


def test_blob_status_with_valid_checkpoint(client, auth, upload, checkpoint):
    b = upload([(f"bs/{uniq()}.py", "a = 1\n")])
    t = checkpoint(added=b)
    r = post(client, auth, "/agents/blob-status", {"blobs": {"checkpoint_id": t}})
    assert r.status_code == 200
    assert r.json()["checkpoint_not_found"] is False
    assert r.json()["unknown_blob_names"] == []


def test_blob_status_null_fields(client, auth):
    r = post(client, auth, "/agents/blob-status", {"blobs": {"checkpoint_id": None, "added_blobs": None}})
    assert r.status_code == 200


# ---------------------------------------------------------------- codebase-retrieval


def retrieve(client, auth, query, added=None, checkpoint_id=None, **extra):
    return post(client, auth, "/agents/codebase-retrieval", {
        "information_request": query,
        "blobs": {"checkpoint_id": checkpoint_id, "added_blobs": added},
        **extra,
    })


def test_retrieval_scope_required_400(client, auth):
    r = retrieve(client, auth, "anything")
    assert r.status_code == 400
    assert "SCOPE_REQUIRED" in detail_text(r)
    r = post(client, auth, "/agents/codebase-retrieval", {"information_request": "x"})
    assert r.status_code == 400
    assert "SCOPE_REQUIRED" in detail_text(r)


def test_retrieval_empty_request_422(client, auth):
    r = retrieve(client, auth, "", added=["a" * 64])
    assert r.status_code == 422


def test_retrieval_invalid_token_400(client, auth):
    r = retrieve(client, auth, "x", checkpoint_id="garbage")
    assert r.status_code == 400
    assert "INVALID_CHECKPOINT_TOKEN" in detail_text(r)


def test_retrieval_missing_checkpoint_404(client, auth):
    r = retrieve(client, auth, "x", checkpoint_id=f"{uniq()}:5")
    assert r.status_code == 404
    assert "NEEDS_RESET" in detail_text(r)


FILES = [
    ("src/calc.py", "def add_numbers(a, b):\n    \"\"\"Add two numbers.\"\"\"\n    return a + b\n\n\ndef multiply_numbers(a, b):\n    return a * b\n"),
    ("src/greeter.py", "class Greeter:\n    def greet(self, name):\n        return f'Hello, {name}!'\n"),
    ("docs/readme.md", "# Project\n\nThis project demonstrates arithmetic helpers and greeting utilities.\n"),
]


def _assert_formatted(text):
    assert text.startswith("The following code sections were retrieved:")
    assert re.search(r"^Path: .+$", text, re.M)
    assert re.search(r"^Lines: .+$", text, re.M)
    assert re.search(r"^ {0,5}\d+\t", text, re.M), "代码行应为 {n:>6}\\t 格式"


def test_retrieval_with_added_blobs(client, auth, upload):
    tag = uniq()
    files = [(f"{tag}/{p}", c) for p, c in FILES]
    names = upload(files)
    import time

    # 索引是异步的；轮询到非空为止（最长约 30s）。
    body = None
    for _ in range(30):
        r = retrieve(client, auth, "add two numbers", added=names)
        assert r.status_code == 200, r.text
        body = r.json()
        if body["formatted_retrieval"].startswith("The following code sections were retrieved:"):
            break
        time.sleep(1)
    assert isinstance(body["codebase_retrieval_elapsed_ms"], int)
    assert not isinstance(body["codebase_retrieval_elapsed_ms"], bool)
    assert isinstance(body["formatted_retrieval"], str)
    _assert_formatted(body["formatted_retrieval"])
    assert tag in body["formatted_retrieval"]


def test_retrieval_with_checkpoint_scope(client, auth, upload, checkpoint):
    import time

    tag = uniq()
    names = upload([(f"{tag}/{p}", c) for p, c in FILES])
    token = checkpoint(added=names)
    body = None
    for _ in range(30):
        r = retrieve(client, auth, "greeter class hello", checkpoint_id=token)
        assert r.status_code == 200, r.text
        body = r.json()
        if tag in body["formatted_retrieval"]:
            break
        time.sleep(1)
    assert tag in body["formatted_retrieval"]
    _assert_formatted(body["formatted_retrieval"])


def test_retrieval_extra_fields_and_chat_history_ignored(client, auth, upload):
    names = upload([(f"{uniq()}/a.py", "def foo():\n    return 1\n")])
    r = retrieve(client, auth, "foo", added=names, chat_history=[{"role": "user", "content": "hi"}], mystery=1)
    assert r.status_code == 200
    assert isinstance(r.json()["codebase_retrieval_elapsed_ms"], int)


def test_retrieval_unicode_query_and_content(client, auth, upload):
    tag = uniq()
    names = upload([(f"{tag}/u.py", "def 问候(名字):\n    # 向用户打招呼\n    return '你好，' + 名字\n")])
    r = retrieve(client, auth, "如何向用户打招呼", added=names)
    assert r.status_code == 200
    assert isinstance(r.json()["formatted_retrieval"], str)


def test_retrieval_unknown_blobs_does_not_crash(client, auth):
    r = retrieve(client, auth, "anything", added=["e" * 64])
    assert r.status_code == 200
    assert isinstance(r.json()["formatted_retrieval"], str)


def test_malformed_json_is_422(client, auth):
    r = client.post("/find-missing", content=b"{not json", headers={**auth, "Content-Type": "application/json"})
    assert r.status_code == 422
