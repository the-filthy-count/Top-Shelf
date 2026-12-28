import ast
import asyncio
import json
from pathlib import Path
import tempfile
import time
import unittest

source = ast.parse((Path(__file__).resolve().parents[1] / "main.py").read_text())
class PerformerLoadingTests(unittest.TestCase):
    def test_stub_cache_is_ignored_and_not_written(self):
        names = {"_performer_popup_cache_get", "_performer_popup_cache_set"}
        with tempfile.TemporaryDirectory() as directory:
            ns = {"json": json, "time": time, "_PERFORMER_POPUP_TTL_S": 3600, "_performer_popup_cache_dir": lambda: Path(directory)}
            exec(compile(ast.Module(body=[n for n in source.body if isinstance(n, ast.FunctionDef) and n.name in names], type_ignores=[]), "main.py", "exec"), ns)
            path = Path(directory) / "old.json"
            path.write_text(json.dumps({"is_stub": True}))
            self.assertIsNone(ns["_performer_popup_cache_get"]("old"))
            ns["_performer_popup_cache_set"]("new", {"is_stub": True})
            self.assertFalse((Path(directory) / "new.json").exists())
            ns["_performer_popup_cache_set"]("good", {"is_stub": False})
            self.assertEqual(ns["_performer_popup_cache_get"]("good"), {"is_stub": False})

    def test_tpdb_exact_name_fallback_tries_slug_and_rejects_ambiguity(self):
        from types import SimpleNamespace
        names = [{"name": "Rosa Josefin", "id": "site", "slug": "rosa-josefin"}]
        response = SimpleNamespace(status_code=200, json=lambda: {"data": names})
        ns = {
            "database_http": SimpleNamespace(get=lambda *a, **k: response),
            "_tpdb_headers": dict, "TPDB_PERFORMER_SEARCH": "search",
            "_tpdb_performer_fetch": lambda key: names[0] if key == "rosa-josefin" else None,
        }
        node = next(n for n in source.body if isinstance(n, ast.FunctionDef) and n.name == "_tpdb_performer_fetch_by_name")
        exec(compile(ast.Module(body=[node], type_ignores=[]), "main.py", "exec"), ns)
        fetch = ns[node.name]
        self.assertEqual(fetch("Rosa Josefin", exact_only=True), names[0])
        self.assertIsNone(fetch("Rosa", exact_only=True))
        names.append({"name": "Rosa Josefin", "id": "other"})
        self.assertIsNone(fetch("Rosa Josefin", exact_only=True))

    def test_tpdb_cast_prefers_canonical_parent_over_site_id(self):
        node = next(n for n in source.body if isinstance(n, ast.FunctionDef) and n.name == "_tpdb_credit_identity")
        ns = {}
        exec(compile(ast.Module(body=[node], type_ignores=[]), "main.py", "exec"), ns)
        resolve = ns[node.name]
        parent = {"name": "Rosa Josefin", "id": "f761c4b9-04c8-4af4-96af-dea030b46ab7"}
        for credit in ({"performer": {"id": "site", "parent": parent}},
                       {"performer": {"id": "site"}, "parent": parent}):
            performer, identity = resolve(credit)
            self.assertEqual(performer["id"], "site")
            self.assertEqual(identity, parent)

    def test_library_tpdb_identity_is_fetched(self):
        endpoint = next(n for n in source.body if isinstance(n, ast.AsyncFunctionDef) and n.name == "api_performer_popup")
        gather = next(n for n in endpoint.body if isinstance(n, ast.AsyncFunctionDef) and n.name == "_gather_tpdb_by_id")
        async def run(fn, value):
            return fn(value)
        ns = {"run_in_threadpool": run, "_tpdb_performer_fetch": lambda value: {"id": value}}
        exec(compile(ast.Module(body=[gather], type_ignores=[]), "main.py", "exec"), ns)
        for row, clicked, expected in [(None, "remote", "remote"), ({"match_tpdb_id": "saved"}, "remote", "saved"), ({}, "remote", "remote")]:
            ns.update(row=row, tid_arg=clicked)
            self.assertEqual(asyncio.run(ns["_gather_tpdb_by_id"]()), {"id": expected})

if __name__ == "__main__":
    unittest.main()
