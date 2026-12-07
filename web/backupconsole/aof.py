"""Redis 7 多部分 AOF（MP-AOF）目录的清单解析、快照复制与校验。

Redis 7 的 AOF 目录结构：
    appendonlydir/
        appendonly.aof.manifest          # 清单：file <name> seq <n> type b|i
        appendonly.aof.<seq>.base.rdb    # 重写产生的基础数据（RDB 前导）
        appendonly.aof.<seq>.incr.aof    # 增量 AOF 命令流

封存复制时严格以清单为准：先复制清单列出的全部数据文件，最后写入清单副本，
并在目标目录重新解析校验。重写切换（清单原子换代、旧文件删除）若与复制
相撞，会在这里以 CollisionError/ManifestError 暴露，由封存流程重试。
"""
import hashlib
import re
import shutil
from dataclasses import dataclass
from pathlib import Path

MANIFEST_NAME = "appendonly.aof.manifest"
_LINE_RE = re.compile(r"^\s*file\s+(\S+)\s+seq\s+(\d+)\s+type\s+([A-Za-z])\s*$")
_COPY_CHUNK = 1 << 20


class ManifestError(RuntimeError):
    """清单缺失/无法解析/目标目录校验失败。"""


class CollisionError(RuntimeError):
    """复制过程中撞上 Redis 重写切换：清单与文件代次不一致或文件消失。"""


@dataclass
class AofEntry:
    name: str
    seq: int
    ftype: str  # b = base rdb, i = incremental aof


def parse_manifest(manifest_path):
    path = Path(manifest_path)
    try:
        text = path.read_text(encoding="utf-8")
    except FileNotFoundError as exc:
        raise ManifestError(f"缺少 AOF 清单文件: {path}") from exc

    entries = []
    for lineno, line in enumerate(text.splitlines(), start=1):
        stripped = line.strip()
        if not stripped or stripped.startswith("#"):
            continue
        match = _LINE_RE.match(stripped)
        if not match:
            raise ManifestError(f"{path} 第 {lineno} 行无法解析: {stripped!r}")
        name = match.group(1)
        # 只允许清单目录内的裸文件名，防止异常路径
        if "/" in name or "\\" in name or ".." in name or not name.startswith("appendonly.aof."):
            raise ManifestError(f"清单条目文件名异常: {name!r}")
        entries.append(AofEntry(name=name, seq=int(match.group(2)), ftype=match.group(3)))

    if not entries:
        raise ManifestError(f"AOF 清单中没有任何文件条目: {path}")
    return text, entries


def sha256_file(path) -> str:
    digest = hashlib.sha256()
    with open(path, "rb") as handle:
        while True:
            chunk = handle.read(_COPY_CHUNK)
            if not chunk:
                break
            digest.update(chunk)
    return digest.hexdigest()


def _copy_file_hashed(src: Path, dst: Path):
    digest = hashlib.sha256()
    with open(src, "rb") as fin, open(dst, "wb") as fout:
        while True:
            chunk = fin.read(_COPY_CHUNK)
            if not chunk:
                break
            digest.update(chunk)
            fout.write(chunk)
    return digest.hexdigest(), dst.stat().st_size


def validate_aof_dir(aof_dir) -> list:
    """重新解析目录内清单并确认每个被引用文件都存在。"""
    aof_dir = Path(aof_dir)
    _text, entries = parse_manifest(aof_dir / MANIFEST_NAME)
    for entry in entries:
        if not (aof_dir / entry.name).is_file():
            raise ManifestError(f"AOF 目录校验失败：清单引用的文件不存在: {entry.name}（{aof_dir}）")
    return entries


def copy_aof_snapshot(src_dir, dst_dir) -> dict:
    """把一个 MP-AOF 目录（清单 + 数据文件）复制到新目录。

    返回 {"manifest": 文件名, "manifest_sha256": ..., "files": [{name,seq,type,size,sha256}]}。
    目标目录若已存在会先清空（调用方保证是一次性工作目录）。
    """
    src_dir = Path(src_dir)
    dst_dir = Path(dst_dir)

    manifest_text, entries = parse_manifest(src_dir / MANIFEST_NAME)

    if dst_dir.exists():
        shutil.rmtree(dst_dir)
    dst_dir.mkdir(parents=True, exist_ok=True)

    files_meta = []
    for entry in entries:
        src_file = src_dir / entry.name
        try:
            if not src_file.is_file():
                raise CollisionError(
                    f"清单引用的数据文件不存在: {entry.name}（可能正撞上重写切换）"
                )
            dst_file = dst_dir / entry.name
            digest, size = _copy_file_hashed(src_file, dst_file)
        except FileNotFoundError as exc:
            raise CollisionError(
                f"复制 {entry.name} 时文件消失（重写切换/旧文件回收）: {exc}"
            ) from exc
        except OSError as exc:
            raise CollisionError(f"复制 {entry.name} 失败: {exc}") from exc

        files_meta.append(
            {
                "name": entry.name,
                "seq": entry.seq,
                "type": entry.ftype,
                "size": size,
                "sha256": digest,
            }
        )

    # 清单最后写入：使用我们读到的那份清单原文，保证副本内部代次自洽
    manifest_dst = dst_dir / MANIFEST_NAME
    manifest_dst.write_text(manifest_text, encoding="utf-8")

    validate_aof_dir(dst_dir)
    return {
        "manifest": MANIFEST_NAME,
        "manifest_sha256": sha256_file(manifest_dst),
        "files": files_meta,
    }
