#!/usr/bin/env python3
"""
Font subsetting for《2011 木星事件：黑匣子》Unity WebGL.

Collects every character referenced in the game's C# source + string tables, then subsets a
CJK source font down to that exact charset and writes it to Assets/Resources/game_font.ttf,
plus a charset manifest at Assets/Resources/font_charset.txt for runtime missing-glyph filtering.

Usage:
    pip install fonttools
    python3 tools/subset_font.py --source /path/to/NotoSansSC-Regular.otf
"""
import argparse
import os
import re
import sys

def collect_chars(roots):
    chars = set()
    # Always include the replacement glyph and basic ASCII.
    chars.update(chr(c) for c in range(0x20, 0x7F))
    chars.add("\u25a1")  # □ replacement glyph
    for root in roots:
        for dirpath, _, files in os.walk(root):
            for fn in files:
                if not fn.endswith(".cs"):
                    continue
                path = os.path.join(dirpath, fn)
                with open(path, encoding="utf-8", errors="ignore") as f:
                    chars.update(f.read())
    return "".join(sorted(chars))

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--source", required=True, help="source CJK font (.ttf/.otf)")
    ap.add_argument("--scripts", default="Assets/Scripts", help="C# source root")
    ap.add_argument("--out", default="Assets/Resources/game_font.ttf")
    ap.add_argument("--charset-out", default="Assets/Resources/font_charset.txt")
    args = ap.parse_args()

    from fontTools import subset
    from fontTools.ttLib import TTFont

    text = collect_chars([args.scripts])
    print(f"[font] collected {len(text)} unique chars")

    os.makedirs(os.path.dirname(args.out), exist_ok=True)
    options = subset.Options()
    options.flavor = None
    font = subset.load_font(args.source, options)
    subsetter = subset.Subsetter(options=options)
    subsetter.populate(text=text)
    subsetter.subset(font)
    subset.save_font(font, args.out, options)
    print(f"[font] wrote {args.out}")

    # Emit the charset manifest (only chars that survived).
    kept = "".join(c for c in text if ord(c) in TTFont(args.out).getBestCmap())
    with open(args.charset_out, "w", encoding="utf-8") as f:
        f.write(kept)
    print(f"[font] wrote charset manifest {args.charset_out} ({len(kept)} glyphs)")

if __name__ == "__main__":
    sys.exit(main())
