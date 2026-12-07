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
import os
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


def same_filesystem(path_a, path_b) -> bool:
    """两个路径是否位于同一文件系统（st_dev 相同）；无法判定时返回 False。"""
    try:
        return Path(path_a).stat().st_dev == Path(path_b).stat().st_dev
    except OSError:
        return False


def _link_or_copy_file(src: Path, dst: Path) -> tuple[str, int]:
    """把恢复点中的一个不可变数据文件放入恢复工作区。

    优先 ``os.link`` 硬链接：同一卷上两个目录项共享同一 inode/数据块，
    不额外占用一份磁盘，也不产生数据字节复制。硬链接失败（跨设备 EXDEV、
    文件系统不支持硬链接、权限/只读等）时回退为逐字节完整复制。

    返回 ``(action, bytes_copied)``，action 为 ``"linked"`` 或 ``"copied"``；
    硬链接时 bytes_copied=0，复制时为文件字节数。
    """
    try:
        os.link(src, dst)
        return "linked", 0
    except OSError:
        _digest, size = _copy_file_hashed(src, dst)
        return "copied", size


def prepare_recovery_workspace(src_dir, dst_dir, share_base: bool = True) -> dict:
    """为页面“启动独立 Redis 恢复”准备本轮工作 AOF 目录。

    与封存/校验用的 :func:`copy_aof_snapshot`（始终完整复制）不同，受管恢复
    实例是常驻的、允许值班员在 6390 上做演练写入与 ``BGREWRITEAOF``，因此
    准备时按文件的可变性区别对待：

    - ``*.base.rdb``（清单 type=b）：重写产生的基础 RDB 一旦归档即不可变，
      Redis 运行期只会在重写换代时*新建*更高 seq 的 base 并回收旧文件
      （unlink 工作区目录项，不影响归档目录项）。同一卷且开启共享时对它
      建硬链接复用数据，避免“启动一次恢复就完整多放一份基础 RDB”。
    - ``appendonly.aof.manifest`` 与 ``*.incr.aof``（type=i）：恢复演练的
      写入会追加 incr，``BGREWRITEAOF`` 会换代/重写清单；这两类必须做私有
      字节副本，否则追加/截断会经共享 inode 写回归档，破坏“归档清单和数据
      文件保持原字节”的不变量。
    - 硬链接不可用（跨卷或文件系统不支持）时基础 RDB 自动回退完整复制，
      恢复流程不受影响（“卷不支持复用时可完整复制”）。

    目标目录若已存在会先清空（调用方保证是本轮一次性工作区）。返回本次
    准备的实际复制字节统计，供页面展示“本次准备实际复制的数据文件字节数”。
    """
    src_dir = Path(src_dir)
    dst_dir = Path(dst_dir)

    manifest_text, entries = parse_manifest(src_dir / MANIFEST_NAME)

    if dst_dir.exists():
        shutil.rmtree(dst_dir)
    dst_dir.mkdir(parents=True, exist_ok=True)

    same_volume = same_filesystem(src_dir, dst_dir)
    files_meta = []
    copied_data_bytes = 0
    shared_data_bytes = 0
    linked_count = 0
    copied_count = 0

    for entry in entries:
        src_file = src_dir / entry.name
        if not src_file.is_file():
            raise ManifestError(
                f"恢复准备失败：清单引用的数据文件不存在: {entry.name}（{src_dir}）"
            )
        size = src_file.stat().st_size
        dst_file = dst_dir / entry.name

        action = "copied"
        bytes_copied = size
        if share_base and entry.ftype == "b" and same_volume:
            action, bytes_copied = _link_or_copy_file(src_file, dst_file)
        else:
            _copy_file_hashed(src_file, dst_file)

        if action == "linked":
            linked_count += 1
            shared_data_bytes += size
        else:
            copied_count += 1
            copied_data_bytes += int(bytes_copied)

        files_meta.append(
            {
                "name": entry.name,
                "seq": entry.seq,
                "type": entry.ftype,
                "size": size,
                "action": action,  # linked = 同卷硬链接共享；copied = 私有完整复制
                "bytes_copied": int(bytes_copied),
            }
        )

    # 清单始终私有复制（恢复实例重写时会换代该文件）
    manifest_dst = dst_dir / MANIFEST_NAME
    manifest_dst.write_text(manifest_text, encoding="utf-8")
    manifest_bytes = manifest_dst.stat().st_size

    validate_aof_dir(dst_dir)

    total_data_bytes = sum(f["size"] for f in files_meta)
    if linked_count > 0 and copied_count == 0:
        mode = "hardlink-share"
    elif linked_count > 0:
        mode = "mixed"
    else:
        mode = "full-copy"

    return {
        "manifest": MANIFEST_NAME,
        "share_enabled": bool(share_base),
        "same_volume": same_volume,
        "mode": mode,
        "workspace": str(dst_dir.parent),
        "total_data_bytes": total_data_bytes,
        "copied_data_bytes": copied_data_bytes,
        "shared_data_bytes": shared_data_bytes,
        "manifest_bytes": manifest_bytes,
        "linked_count": linked_count,
        "copied_count": copied_count,
        "files": files_meta,
    }
