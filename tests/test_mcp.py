"""In-process MCP contract: attachment binding, cached data and recovery."""
import base64
import hashlib
import json
import importlib

import pytest
from fastmcp import Client

from flarith.cache import ProfileCache
from flarith.download import Downloaded
from flarith.proto.spark import spark_sampler_pb2

server = importlib.import_module("flarith.mcp")
FILE = {
    "download_url": "https://public.example/files/a?sig=secret",
    "file_id": "sediment://file_example",
}


def sample() -> bytes:
    obj = spark_sampler_pb2.SamplerData()
    obj.metadata.start_time = 100
    obj.metadata.end_time = 200
    obj.threads.add().name = "main"
    return obj.SerializeToString()


@pytest.fixture(autouse=True)
def fresh_cache(monkeypatch):
    monkeypatch.setattr(server, "cache", ProfileCache(rss_reader=lambda: 25 * 1048576))
    from flarith.upload import UploadStore
    monkeypatch.setattr(server, "uploads", UploadStore())


async def test_fileparams_metadata_and_mcp_roundtrip(monkeypatch):
    raw = sample()
    digest = hashlib.sha256(raw).hexdigest()
    calls = []

    def fake_download(url, _cache, *, native_file):
        calls.append((url, native_file))
        return Downloaded(raw, digest, 1.0)

    monkeypatch.setattr(server, "download_https", fake_download)
    async with Client(server.mcp) as client:
        tools = {t.name: t for t in await client.list_tools()}
        assert {"import_chatgpt_file", "open_profile", "describe_profile",
                "release_profile", "describe_schema", "read_fields", "read_raw",
                "search_symbols", "get_call_tree", "query_frames",
                "query_metrics"} <= set(tools)
        raw_tool = tools["import_chatgpt_file"].model_dump(by_alias=True)
        meta = raw_tool.get("_meta") or raw_tool.get("meta")
        assert meta["openai/fileParams"] == ["file"]
        schema = raw_tool["inputSchema"]
        assert "file" in schema["required"]
        props = schema["properties"]["file"]
        if "$ref" in props:
            props = schema["$defs"][props["$ref"].rsplit("/", 1)[1]]
        assert {"download_url", "file_id"} <= set(props["required"])

        loaded = await client.call_tool("import_chatgpt_file", {
            "file": FILE, "expected_sha256": digest,
        })
        assert not loaded.is_error
        assert loaded.data["ok"] and loaded.data["transport_sha256"] == digest
        reference = loaded.data["profile_ref"]
        assert reference == "sha256:" + digest

        details = await client.call_tool("describe_profile", {"profile_ref": reference})
        assert details.data["ok"]
        assert details.data["threads"][0]["name"] == "main"
        removed = await client.call_tool("release_profile", {"profile_ref": reference})
        assert removed.data["ok"]
        absent = await client.call_tool("describe_profile", {"profile_ref": reference})
        assert absent.data["error"]["code"] == "PROFILE_NOT_FOUND"
        assert absent.data["error"]["recovery_methods"] == [
            "import_chatgpt_file", "open_profile", "import_profile_chunk"
        ]
        recovered = await client.call_tool("import_chatgpt_file", {"file": FILE})
        assert recovered.data["profile_ref"] == reference
        assert calls == [(FILE["download_url"], True)] * 2


async def test_spark_url_native_sha_mismatch_and_no_leaks(monkeypatch):
    raw = sample()
    digest = hashlib.sha256(raw).hexdigest()

    def fake_download(url, _cache, *, native_file):
        assert url == "https://spark-usercontent.lucko.me/abcdefghij" or native_file
        return Downloaded(raw, digest, 2.0)

    monkeypatch.setattr(server, "download_https", fake_download)
    async with Client(server.mcp) as client:
        mismatch = await client.call_tool("import_chatgpt_file", {
            "file": FILE, "expected_sha256": "0" * 64,
        })
        assert mismatch.data["error"]["code"] == "CONTENT_MISMATCH"
        opened = await client.call_tool("open_profile", {"profile": "abcdefghij"})
        assert opened.data["ok"]
        invalid = await client.call_tool("open_profile", {
            "profile": "https://127.0.0.1:443/abcdefghij"
        })
        assert invalid.data["error"]["code"] == "INVALID_QUERY"
        assert "secret" not in str(invalid.data)


async def test_real_streamable_http_entrypoint():
    """Run the shipped server entrypoint over HTTP, not an in-process client."""
    import asyncio
    import os
    from pathlib import Path
    import socket
    import subprocess
    import sys
    import tempfile

    root = Path(__file__).resolve().parents[1]
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as probe:
        probe.bind(("127.0.0.1", 0))
        port = probe.getsockname()[1]

    with tempfile.TemporaryFile() as output:
        process = subprocess.Popen(
            [sys.executable, "mcp_server.py"],
            cwd=root,
            env={**os.environ, "PORT": str(port)},
            stdout=output,
            stderr=subprocess.STDOUT,
        )
        try:
            ready = False
            for _ in range(80):
                if process.poll() is not None:
                    break
                try:
                    with socket.create_connection(("127.0.0.1", port), timeout=0.1):
                        ready = True
                        break
                except OSError:
                    await asyncio.sleep(0.1)
            if not ready:
                output.seek(0)
                pytest.fail("HTTP server did not start: " + output.read(2048).decode(errors="replace"))

            async with Client(f"http://127.0.0.1:{port}/mcp") as client:
                definitions = {t.name: t for t in await client.list_tools()}
                assert len(definitions) == 18
                assert {"compare_time_ranges", "query_subtree_hotspots"} <= definitions.keys()
                meta = definitions["import_chatgpt_file"].model_dump(by_alias=True)
                assert (meta.get("_meta") or meta.get("meta"))["openai/fileParams"] == ["file"]
                assert "query_entity_distribution" in definitions
                portable = definitions["import_profile_chunk"].model_dump(by_alias=True)
                assert "openai/fileParams" not in (portable.get("_meta") or portable.get("meta") or {})
                assert "data_base64" in portable["inputSchema"]["required"]
                raw = sample()
                digest = hashlib.sha256(raw).hexdigest()
                first = await client.call_tool("import_profile_chunk", {
                    "data_base64": base64.b64encode(raw[:5]).decode(),
                    "total_bytes": len(raw), "expected_sha256": digest,
                })
                assert first.data["ok"] and not first.data["complete"]
                second = await client.call_tool("import_profile_chunk", {
                    "data_base64": base64.b64encode(raw[5:]).decode(),
                    "total_bytes": len(raw), "expected_sha256": digest,
                    "upload_id": first.data["upload_id"],
                    "offset": first.data["next_offset"],
                })
                assert second.data["complete"] and second.data["profile_ref"] == "sha256:" + digest
                details = await client.call_tool("describe_profile", {
                    "profile_ref": second.data["profile_ref"],
                })
                assert details.data["ok"] and details.data["threads"][0]["name"] == "main"
                assert "fields" in definitions["read_fields"].input_schema["properties"]
                result = await client.call_tool(
                    "open_profile", {"profile": "http://127.0.0.1/private"}
                )
                assert not result.is_error
                assert result.data["error"]["code"] == "INVALID_QUERY"
                missing = await client.call_tool(
                    "describe_profile", {"profile_ref": "sha256:" + "0" * 64}
                )
                assert missing.data["error"]["code"] == "PROFILE_NOT_FOUND"
        finally:
            if process.poll() is None:
                process.terminate()
                try:
                    process.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait(timeout=5)



def test_raw_mcp_page_budget_and_exact_continuation():
    mib = 1024 * 1024
    data = bytes([0xff]) * (4 * mib + 113)
    ref = "sha256:" + "0" * 64
    default = server._budgeted_read_raw(data, ref, 0, 2 * mib)
    assert default["returned_bytes"] == 2 * mib
    assert not default["size_limit_adjusted"]

    pages = []
    offset = 0
    adjusted = False
    while True:
        page = server._budgeted_read_raw(data, ref, offset, 4 * mib)
        assert page["mcp_response_bytes"] == server._framed_size({"ok": True, **page})
        assert page["mcp_response_bytes"] < 4 * mib
        assert page["requested_bytes"] == 4 * mib
        assert page["returned_bytes"] > 0
        pages.append(base64.b64decode(page["data_base64"]))
        adjusted |= page["size_limit_adjusted"]
        if not page["has_more"]:
            assert page["next_offset"] is None and page["next_request"] is None
            break
        assert page["next_request"] == {
            "profile_ref": ref, "offset": page["next_offset"], "limit": 4 * mib,
        }
        offset = page["next_offset"]
    assert adjusted
    assert b"".join(pages) == data


async def test_read_raw_single_mcp_text_content_and_default_limit():
    raw = sample()
    ref = server.cache.load(raw)
    async with Client(server.mcp) as client:
        definitions = {tool.name: tool for tool in await client.list_tools()}
        assert definitions["read_raw"].input_schema["properties"]["limit"]["default"] == 2 * 1024 * 1024
        response = await client.call_tool("read_raw", {"profile_ref": ref})
        assert not response.is_error
        assert response.structured_content is None
        assert len(response.content) == 1
        page = json.loads(response.content[0].text)
        assert page["ok"] and page["requested_bytes"] == 2 * 1024 * 1024
        assert base64.b64decode(page["data_base64"]) == raw
        assert page["returned_bytes"] == len(raw)
        assert page["mcp_response_bytes"] == server._framed_size(page)
        assert not page["has_more"] and page["next_request"] is None



async def test_large_raw_page_mcp_roundtrip():
    mib = 1024 * 1024
    obj = spark_sampler_pb2.SamplerData()
    obj.metadata.start_time = 100
    obj.metadata.end_time = 200
    obj.metadata.creator.name = "x" * (4 * mib + 113)
    obj.threads.add().name = "main"
    raw = obj.SerializeToString()
    ref = server.cache.load(raw)

    async with Client(server.mcp) as client:
        result = await client.call_tool("read_raw", {
            "profile_ref": ref, "limit": 4 * mib,
        })
        assert not result.is_error and result.structured_content is None
        assert len(result.content) == 1
        first = json.loads(result.content[0].text)
        assert first["ok"] and first["size_limit_adjusted"]
        assert first["mcp_response_bytes"] < 4 * mib
        assert first["returned_bytes"] < 4 * mib
        assert first["next_request"]["offset"] == first["returned_bytes"]

        tail = await client.call_tool("read_raw", first["next_request"])
        assert not tail.is_error and tail.structured_content is None
        second = json.loads(tail.content[0].text)
        assert not second["has_more"]
        assert first["mcp_response_bytes"] == server._framed_size(first)
        assert second["mcp_response_bytes"] == server._framed_size(second)
        rebuilt = (base64.b64decode(first["data_base64"])
                   + base64.b64decode(second["data_base64"]))
        assert rebuilt == raw


async def test_portable_chunked_gzip_and_retry(monkeypatch):
    import gzip
    from flarith.upload import MAX_UPLOAD_CHUNK_BYTES

    raw = sample()
    payload = gzip.compress(raw)
    digest = hashlib.sha256(payload).hexdigest()
    common = {"total_bytes": len(payload), "expected_sha256": digest}

    def part(start, end):
        return base64.b64encode(payload[start:end]).decode()

    async with Client(server.mcp) as client:
        start = await client.call_tool("import_profile_chunk", {
            **common, "data_base64": part(0, 7),
        })
        assert not start.is_error
        upload = start.data
        assert upload["ok"] and upload["next_offset"] == 7
        assert upload["max_chunk_bytes"] == MAX_UPLOAD_CHUNK_BYTES

        retry = await client.call_tool("import_profile_chunk", {
            **common, "upload_id": upload["upload_id"], "data_base64": part(0, 7),
        })
        assert retry.data["error"]["code"] == "OFFSET_MISMATCH"
        assert retry.data["next_offset"] == 7

        invalid = await client.call_tool("import_profile_chunk", {
            **common, "upload_id": upload["upload_id"], "offset": 7,
            "data_base64": "???",
        })
        assert invalid.data["error"]["code"] == "INVALID_QUERY"

        done = await client.call_tool("import_profile_chunk", {
            **common, "upload_id": upload["upload_id"], "offset": 7,
            "data_base64": part(7, None),
        })
        assert done.data["ok"] and done.data["complete"] and done.data["compressed"]
        assert done.data["transport_sha256"] == digest
        assert done.data["profile_ref"] == "sha256:" + hashlib.sha256(raw).hexdigest()
        assert done.data["transport_bytes"] == len(payload)

        same = await client.call_tool("import_profile_chunk", {
            **common, "data_base64": part(0, None),
        })
        assert same.data["ok"] and same.data["cache_hit"]


async def test_portable_upload_validation_and_abort():
    from flarith.upload import MAX_UPLOAD_CHUNK_BASE64

    raw = sample()
    digest = hashlib.sha256(raw).hexdigest()
    args = {"total_bytes": len(raw), "expected_sha256": digest,
            "data_base64": base64.b64encode(raw).decode()}

    async with Client(server.mcp) as client:
        for updates, code in [
            ({"expected_sha256": "f" * 64}, "CONTENT_MISMATCH"),
            ({"expected_sha256": "bad"}, "INVALID_QUERY"),
            ({"offset": 1}, "INVALID_QUERY"),
            ({"total_bytes": 1}, "INVALID_QUERY"),
            ({"total_bytes": 129 * 1024 * 1024}, "RESOURCE_LIMIT"),
            ({"data_base64": "A" * (MAX_UPLOAD_CHUNK_BASE64 + 4)}, "RESOURCE_LIMIT"),
            ({"upload_id": "0" * 64}, "UPLOAD_NOT_FOUND"),
            ({"data_base64": ""}, "INVALID_QUERY"),
        ]:
            result = await client.call_tool("import_profile_chunk", {**args, **updates})
            assert result.data["error"]["code"] == code

        start = await client.call_tool("import_profile_chunk", {
            **args, "data_base64": base64.b64encode(raw[:1]).decode(),
        })
        uid = start.data["upload_id"]
        aborted = await client.call_tool("abort_profile_upload", {"upload_id": uid})
        assert aborted.data["ok"] and aborted.data["aborted"]
        gone = await client.call_tool("import_profile_chunk", {
            **args, "upload_id": uid, "offset": 1,
            "data_base64": base64.b64encode(raw[1:]).decode(),
        })
        assert gone.data["error"]["code"] == "UPLOAD_NOT_FOUND"
        assert server.cache.references() == ()


def test_upload_store_total_quota_and_expiry(monkeypatch):
    from flarith.cache import Limits, ResourceLimitError
    from flarith import upload

    now = 100.0
    monkeypatch.setattr(upload.time, "monotonic", lambda: now)
    cache = ProfileCache(limits=Limits(max_input_mib=1), rss_reader=lambda: 1)
    store = upload.UploadStore()
    args = {"data_base64": "AA==", "total_bytes": 1024 * 1024,
            "expected_sha256": "0" * 64}
    first = store.append(cache, **args)
    with pytest.raises(ResourceLimitError):
        store.append(cache, **args)
    now += upload.UPLOAD_TTL_SECONDS
    second = store.append(cache, **args)
    assert second["upload_id"] != first["upload_id"]
    with pytest.raises(upload.UploadError, match="UPLOAD_NOT_FOUND"):
        store.abort(first["upload_id"])
    store.abort(second["upload_id"])
