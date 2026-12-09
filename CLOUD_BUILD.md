# 无本地 Unity 的云端打包方案（GameCI / GitHub Actions）

手机上无法运行 Unity 编辑器，但可以用 **免费 GitHub Actions + GameCI** 在云端用 Unity 2022.3 LTS 打出 WebGL 包，全程不需要你装 Unity。

## 一次性准备（约 5 分钟）

1. **建一个 GitHub 仓库**，把本项目整个目录推上去（`.github/workflows/build-webgl.yml` 已写好）。注意 `.gitignore` 已排除 `Library/`、`builds/`、`.builda-*` 等缓存。
   ```bash
   git init && git add . && git commit -m "jupiter-2011"
   git branch -M main && git remote add origin https://github.com/<你>/<仓库>.git
   git push -u origin main
   ```
2. **申请免费 Unity Personal 许可证**：注册/登录 [id.unity.com](https://id.unity.com)，激活 Personal（个人免费）。记下邮箱和密码。
3. **在 GitHub 仓库里添加密钥**：`Settings → Secrets and variables → Actions → New repository secret`，加两个：
   - `UNITY_EMAIL` = 你的 Unity 登录邮箱
   - `UNITY_PASSWORD` = Unity 登录密码
   > 如果你有 Professional 许可证（`.ulf`），改用 `UNITY_LICENSE` 一个密钥代替上面两个。
4. **触发构建**：`Actions → Build WebGL (Unity) → Run workflow`。

## 结果

构建成功后，`Actions` 页的该次运行里下载 `jupiter-2011-webgl` 工件（`jupiter-2011-webgl.zip`），这就是 `builda publish` 要的包。

把 zip 放到项目根，然后（授权已就绪，无需再登录）：
```bash
./.builda-agent/builda publish builds/jupiter-2011-webgl.zip
```
发布成功即进入 Builda App「待发布区」测试；正式上线再在 App 内提审。

## 说明

- GameCI 用的 Unity 版本 `2022.3.52f1` 与 `ProjectSettings/ProjectVersion.txt` 一致。
- 构建方法 `Jupiter2011.Editor.BuildaBuild.BuildWebGLHeadless` 会自动：选 Builda 模板 → Brotli+Fallback → 实例化变体 Keep All → 出 WebGL → 打包 zip（index.html 在根）。
- `com.unity.webrtc 3.0.0-pre.6` 与 `com.unity.nuget.newtonsoft-json` 会在云端由 UPM 自动解析。
- 免费 GitHub Actions 每月 2000 分钟，一次 WebGL 构建约 20–40 分钟。
