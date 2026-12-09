#!/usr/bin/env python3
"""检查仓库工作区文件的换行符分布，定位整文件 diff 的根因。"""
import pathlib
import subprocess

ROOT = pathlib.Path(__file__).resolve().parent.parent


def head_bytes(rel):
    return subprocess.run(
        ["git", "show", f"HEAD:{rel}"], cwd=ROOT, capture_output=True, check=True
    ).stdout


def scan(rel):
    cur = (ROOT / rel).read_bytes()
    old = head_bytes(rel)
    return {
        "cur_crlf": cur.count(b"\r\n"),
        "cur_lf": cur.count(b"\n") - cur.count(b"\r\n"),
        "cur_crcr": cur.count(b"\r\r\n"),
        "head_crlf": old.count(b"\r\n"),
        "head_lf": old.count(b"\n") - old.count(b"\r\n"),
    }


mods = subprocess.run(
    ["git", "diff", "--name-only"], cwd=ROOT, capture_output=True, text=True, check=True
).stdout.split()

for rel in mods:
    print(rel, scan(rel))
