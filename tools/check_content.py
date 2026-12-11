"""코스 콘텐츠 검사 (강사용).

    python tools/check_content.py            # 책 코드 조각, 슬라이드 마크업, 링크 검사
    python tools/check_content.py book/02-first-assets.md
    python tools/check_content.py --external   # 외부 링크(http)도 상태 코드로 확인 (느림)

1. 책의 ```python / ```yaml / ```toml 코드 블록이 그 장의 정답 스냅샷(또는 실습 인프라 파일)에
   그대로 들어 있는지 확인한다. 공백 차이는 무시한다. 설명용 코드는 바로 위 줄에
   <!-- illustrative --> 를 달면 검사하지 않는다.
2. 슬라이드의 <pre><code>, <pre class="mermaid"> 안에 이스케이프하지 않은 < 가 없는지 확인한다.
3. 책과 실습 지시서의 상대 링크가 실제 파일을 가리키는지 확인한다.
"""
from __future__ import annotations

import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
LAB = ROOT / "lab"
CHECKED_LANGS = {"python", "yaml", "toml"}
FENCE = re.compile(r"^(?P<indent>[ \t]*)```(?P<lang>[\w+-]*)[^\n]*\n(?P<body>.*?)^(?P=indent)```[ \t]*$", re.M | re.S)


def norm(text: str) -> str:
    return re.sub(r"\s+", " ", text).strip()


def corpus_for(chapter: int) -> str:
    files: list[Path] = []
    snap = LAB / "solutions" / f"ch{chapter:02d}"
    if chapter == 11:
        snap = LAB / "solutions" / "ch10"
    files += [p for p in snap.rglob("*") if p.is_file() and p.suffix in {".py", ".yaml", ".toml"}]
    if chapter == 0:
        files += list((LAB / "starter" / "py101").glob("*.py"))
    # 실습 인프라는 모든 장이 공유한다
    for extra in ("docker", "scripts", "tests", "datagen"):
        files += [p for p in (LAB / extra).rglob("*") if p.is_file() and p.suffix in {".py", ".yaml", ".yml", ".sh", ".toml"}]
    files += [LAB / "compose.yaml"]
    return "\n".join(norm(p.read_text(encoding="utf-8")) for p in files if "__pycache__" not in p.parts)


def check_book(path: Path) -> list[str]:
    m = re.match(r"(\d\d)-", path.name)
    if not m:
        return []
    chapter = int(m.group(1))
    corpus = corpus_for(chapter)
    text = path.read_text(encoding="utf-8")
    problems = []
    for fm in FENCE.finditer(text):
        lang = fm.group("lang").lower()
        if lang not in CHECKED_LANGS:
            continue
        before = text[: fm.start()].rstrip().splitlines()
        if before and before[-1].strip() == "<!-- illustrative -->":
            continue
        body = norm(fm.group("body"))
        if body and body not in corpus:
            line = text[: fm.start()].count("\n") + 1
            problems.append(f"{path.relative_to(ROOT)}:{line}: {lang} 코드 블록이 스냅샷에 없습니다 (설명용이면 <!-- illustrative -->)")
    return problems


PRE_BLOCK = re.compile(r"<pre[^>]*>(?P<body>.*?)</pre>", re.S)


def check_slide(path: Path) -> list[str]:
    text = path.read_text(encoding="utf-8")
    problems = []
    for m in PRE_BLOCK.finditer(text):
        body = re.sub(r"^\s*<code[^>]*>|</code>\s*$", "", m.group("body").strip())
        if re.search(r"<(?!/?code\b)", body):
            line = text[: m.start()].count("\n") + 1
            problems.append(f"{path.relative_to(ROOT)}:{line}: <pre> 안에 이스케이프하지 않은 '<' 가 있습니다 (&lt; 로)")
    for i, section in enumerate(re.findall(r"<section(?![^>]*title-slide)[^>]*>(.*?)</section>", text, re.S), 1):
        if 'class="notes"' not in section and "<section" not in section:
            problems.append(f"{path.relative_to(ROOT)}: {i}번째 슬라이드에 발표자 노트가 없습니다")
    return problems


LINK = re.compile(r"\]\((?!https?://|mailto:|#)(?P<target>[^)\s]+)\)")


def check_links(path: Path) -> list[str]:
    text = path.read_text(encoding="utf-8")
    problems = []
    for m in LINK.finditer(text):
        target = m.group("target").split("#", 1)[0]
        if not target:
            continue
        if not (path.parent / target).resolve().exists():
            line = text[: m.start()].count("\n") + 1
            problems.append(f"{path.relative_to(ROOT)}:{line}: 링크 대상이 없습니다: {m.group('target')}")
    return problems


EXTERNAL = re.compile(r"\]\((?P<url>https?://[^)\s]+)\)")


def check_external(paths: list[Path]) -> list[str]:
    import urllib.request
    from concurrent.futures import ThreadPoolExecutor

    urls: dict[str, str] = {}
    for p in paths:
        if p.suffix == ".md" and p.exists():
            for m in EXTERNAL.finditer(p.read_text(encoding="utf-8")):
                urls.setdefault(m.group("url"), str(p.relative_to(ROOT)))

    def status(url: str) -> tuple[str, str]:
        req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0 (course-link-check)"})
        try:
            with urllib.request.urlopen(req, timeout=20) as r:
                return url, str(r.status)
        except Exception as e:  # noqa: BLE001
            return url, getattr(e, "code", None) and str(e.code) or type(e).__name__

    with ThreadPoolExecutor(8) as pool:
        results = list(pool.map(status, sorted(urls)))
    return [f"{urls[u]}: 외부 링크 {code}: {u}" for u, code in results if code != "200"]


def main(args: list[str]) -> int:
    external = "--external" in args
    args = [a for a in args if a != "--external"]
    targets = [ROOT / a for a in args] if args else (
        sorted((ROOT / "book").glob("*.md")) + sorted((ROOT / "slides").glob("[0-9]*.html"))
        + sorted((LAB / "exercises").glob("*/README.md")) + [ROOT / "README.md", LAB / "README.md"]
    )
    problems: list[str] = []
    for p in targets:
        if not p.exists():
            continue
        if p.suffix == ".md":
            if p.parent.name == "book":
                problems += check_book(p)
            problems += check_links(p)
        elif p.suffix == ".html":
            problems += check_slide(p)
    if external:
        problems += check_external(targets)
    for line in problems:
        print(line)
    print(f"{len(targets)}개 파일 검사, 문제 {len(problems)}개")
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
