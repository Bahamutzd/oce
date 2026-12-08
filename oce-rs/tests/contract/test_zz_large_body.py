"""超大 body：放在最后运行，避免大文件索引占满服务影响其它用例。"""

from conftest import blob_name, uniq


def test_batch_upload_large_body_over_2mb(client, auth):
    tag = uniq()
    path = f"big/{tag}.py"
    # 每行约 2.7KB 的普通文本：体积 >2MB 但行数少，避免 Python 版因 chunk 数暴增而分钟级阻塞
    content = (f"# {tag} " + "lorem ipsum dolor sit amet " * 100 + "\n") * 800
    assert len(content.encode()) > 2 * 1024 * 1024
    r = client.post("/batch-upload", json={"blobs": [{"path": path, "content": content}]},
                    headers=auth, timeout=300.0)
    assert r.status_code == 200, r.text[:300]
    assert r.json()["blob_names"] == [blob_name(path, content)]
