"""Stands in for a bundler: without one, a mistyped import is a blank page in production."""

from __future__ import annotations

import re
import shutil
import subprocess
import zipfile
from pathlib import Path

import pytest

from polybot.web.app import STATIC, load_assets

ROOT = Path(__file__).resolve().parents[1]
JS = {p.resolve(): p.read_text() for p in STATIC.rglob("*.js")}
IMPORT = re.compile(r'import\s+(?:\*\s+as\s+\w+|\{([^}]*)\})\s+from\s+"([^"]+)"')


def imports(code: str) -> list[tuple[str, str]]:
    return IMPORT.findall(code)


def test_every_import_resolves_to_a_real_export() -> None:
    names = {p.relative_to(STATIC.resolve() / "js").as_posix() for p in JS}
    assert names == {
        "app.js", "api.js", "stream.js", "state.js", "clock.js", "dom.js", "format.js",
        *(f"components/{n}.js" for n in ("header", "inbox", "withdraw", "ruler", "profit-chart", "providers", "account")),
        *(f"views/{n}.js" for n in ("desk", "decisions", "wallet", "system")),
    }
    for path, code in JS.items():
        for names, target in imports(code):
            assert target.startswith("./") or target.startswith("../"), f"{path.name}: bare import {target}"
            dep = (path.parent / target).resolve()
            assert dep in JS, f"{path.name} imports missing {target}"
            for name in filter(None, (n.strip().split(" as ")[0] for n in names.split(","))):
                assert re.search(rf"export (?:async )?(?:const|function|let|class) {re.escape(name)}\b", JS[dep]), (
                    f"{target} has no export {name}"
                )


def test_every_module_is_reachable_from_app() -> None:
    seen, todo = set(), [STATIC.resolve() / "js" / "app.js"]
    while todo:
        path = todo.pop()
        if path not in seen:
            seen.add(path)
            todo += [(path.parent / target).resolve() for _, target in imports(JS[path])]
    assert seen == set(JS), f"dead modules: {sorted(p.name for p in set(JS) - seen)}"


@pytest.mark.skipif(shutil.which("node") is None, reason="node is not installed")
def test_modules_parse() -> None:
    for path in JS:
        run = subprocess.run(["node", "--check", str(path)], capture_output=True, text=True, timeout=30)
        assert run.returncode == 0, f"{path.name}: {run.stderr}"


def test_boundaries() -> None:
    for path, code in JS.items():
        name = path.name
        assert not re.search(r"innerHTML|outerHTML|insertAdjacentHTML|document\.write|\beval\(|new Function", code), (
            f"{name} builds code or HTML from strings"
        )
        assert "fetch(" not in code or name == "api.js", f"{name} must go through api.js"
        assert "EventSource(" not in code or name == "stream.js", f"{name} must not open its own stream"
        assert not re.search(r"""setAttribute\(\s*["']style|\bstyle\s*:|\.style\b|cssText""", code), f"{name} sets inline style"
        assert not re.search(r"\.(href|src)\s*=", code), f"{name} assigns a URL outside h(), which checks it"
        assert "javascript:" not in code
        assert "?v=" not in code


def test_no_sample_data_left() -> None:
    for path, code in JS.items():
        assert not re.search(r"0x[0-9a-fA-F]{40}", code), f"{path.name} has a hardcoded address"
        assert not re.search(r"example\.(com|org)|lorem|Fed officials", code, re.I), f"{path.name} has sample data"


def test_shell_is_public_and_static() -> None:
    html = (STATIC / "index.html").read_text()
    assert not re.search(r"<script(?![^>]*\bsrc=)|<style|\sstyle=|\son\w+=|https?://", html)
    refs = re.findall(r'"/static/\{\{BUILD\}\}/([^"]+)"', html)
    assert {"icon.svg", "css/tokens.css", "css/app.css", "js/app.js"} <= set(refs)
    for ref in refs:
        assert (STATIC / ref).is_file(), ref
    assert '<link rel="icon"' in html and "/static/{{BUILD}}/icon.svg" in html
    assert "?v=" not in html


def test_css_urls_exist() -> None:
    for css in STATIC.rglob("*.css"):
        text = css.read_text()
        assert "@import" not in text and "http" not in text
        for ref in re.findall(r'url\("?([^")]+)"?\)', text):
            assert (css.parent / ref).resolve().is_file(), f"{css.name}: {ref}"


def test_fonts_and_licence() -> None:
    fonts = sorted(p.name for p in (STATIC / "fonts").glob("*.woff2"))
    assert fonts == ["B612-Bold.woff2", "B612-Regular.woff2", "B612Mono-Regular.woff2"]
    for name in fonts:
        assert (STATIC / "fonts" / name).read_bytes()[:4] == b"wOF2"
    assert "SIL OPEN FONT LICENSE" in (STATIC / "fonts" / "OFL.txt").read_text().upper()


def test_build_hash_follows_content(tmp_path: Path) -> None:
    (tmp_path / "a.js").write_text("export const a = 1;\n")
    (tmp_path / ".hidden").write_text("not served")
    _, first = load_assets(tmp_path)
    assets, again = load_assets(tmp_path)
    assert first == again and len(first) == 16 and set(assets) == {"a.js"}
    (tmp_path / "a.js").write_text("export const a = 2;\n")
    assert load_assets(tmp_path)[1] != first


@pytest.mark.skipif(shutil.which("uv") is None, reason="uv is not installed")
def test_wheel_ships_every_static_file(tmp_path: Path) -> None:
    run = subprocess.run(
        ["uv", "build", "--wheel", "--out-dir", str(tmp_path)], cwd=ROOT, capture_output=True, text=True, timeout=300,
    )
    assert run.returncode == 0, run.stderr
    (wheel,) = tmp_path.glob("*.whl")
    names = set(zipfile.ZipFile(wheel).namelist())
    want = {
        "polybot/web/static/" + p.relative_to(STATIC).as_posix()
        for p in STATIC.rglob("*")
        if p.is_file() and p.suffix in {".js", ".css", ".woff2", ".svg", ".html", ".txt"}
    }
    assert want and want <= names, sorted(want - names)
