#!/usr/bin/env bash
# 一键把本工程推到 GitHub，触发云端 WebGL 构建。
# 用法: ./tools/push_to_github.sh https://github.com/<你的用户名>/<仓库名>.git
set -euo pipefail

REPO_URL="${1:?用法: ./tools/push_to_github.sh https://github.com/<你>/<仓库>.git}"
cd "$(dirname "$0")/.."

echo ">> 初始化 git ..."
git init -q 2>/dev/null || true

echo ">> 添加并提交 ..."
git add -A
git commit -q -m "jupiter-2011: Unity WebGL client + Rust Room" || echo "    (无新变更)"

echo ">> 设置 main 分支与远程 ..."
git branch -M main
git remote remove origin 2>/dev/null || true
git remote add origin "$REPO_URL"

echo ">> 推送（首次会要求 GitHub 账号 / Personal Access Token）..."
git push -u origin main

echo ">> 完成。到 GitHub 仓库: Settings → Secrets → Actions 添加 UNITY_EMAIL / UNITY_PASSWORD，再 Actions → Run workflow。"
