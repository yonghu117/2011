# 交接文案：《2011 木星事件：黑匣子》Unity 联机游戏

把下面「---」之间的内容整段复制给接手的 AI 即可。

---

## 任务

你要开发一款 **5 人联机的第一人称 3D 恐怖游戏**，名为《2011 木星事件：黑匣子》。
引擎 **Unity WebGL**，联机用 **Builda Online**（Unity SDK `com.cysj.online`），最终上传到 **Builda App**。
玩法参照罗布乐思上的「Jupiter Incident: 2011 木星事件」服务器。

## 先读这些文件（按顺序）

项目目录：`/root/workspace/jupiter-2011/`

| 顺序 | 文件 | 内容 |
|------|------|------|
| 1 | `GAME_PROMPT.md` | **完整的游戏设计指令**，310 行，13 个章节。所有玩法、数值、界面、素材、技术要求都在这里，以它为准 |
| 2 | `.builda-agent/SKILL.md` | Builda 工具链使用说明（安装 SDK、上传、联机） |
| 3 | `AGENTS.md` | 项目级的 Builda 工具说明 |
| 4 | `assets/concept/station_floorplan.png` | 空间站平面图 |
| 5 | `assets/concept/rooms_concept.png` | 6 个房间的概念图 |
| 6 | `assets/concept/key_design.png` | 怪物 Key 的设定图 |
| 7 | `assets/concept/quest_ui.png` | 任务栏 / 平板 UI 示意图 |
| 8 | `assets/concept/roblox_reference_class.jpg` | 罗布乐思版开局"选职业"界面参考 |
| 9 | `assets/concept/roblox_reference_recorder.jpg` | 罗布乐思版黑匣子录音界面参考 |
| 10 | `assets/sprites/key.png` | Key 的透明底立绘（1025×1993），可直接用于图片转 3D |
| 11 | `assets/sprites/key_small.png` | 同上的小尺寸版 |
| 12 | `tools/draw_scenes.py` | 生成上面几张示意图的脚本，一般不需要动 |

## 工作顺序

1. 读 `GAME_PROMPT.md` 全文。
2. 在项目根目录运行 `./.builda-agent/builda check`，然后 `./.builda-agent/builda sdk install --with-online`。
   读 `.builda-agent/sdk-guidance/<版本>/SKILL.md`，以及 `md_sdk_unity.md`、`md_sdk_player.md`、`md_unity_webgl.md`。
3. 用 Unity 建一个 WebGL 工程，放到项目目录下的 `unity/` 子目录（Unity 工程需要 `ProjectSettings/ProjectVersion.txt`，
   `builda` 命令要在那个目录下运行）。
4. 按 `GAME_PROMPT.md` 的第十三节「验收标准」逐条实现和验证。
5. 打包 WebGL 构建（zip），`./.builda-agent/builda auth` 后用 `./.builda-agent/builda publish <zip>` 上传。

## 几个关键点（细节都在 GAME_PROMPT.md）

- **玩家头像**：用 `BuildaSDK.Whoami` 拿当前玩家头像，`BuildaSDK.GetRoleInfo` 拿队友头像；贴在方块人椭圆球头的正面。
- **怪物 Key**：黄铜色人脸钥匙，悬浮、一上一下、有血条、能被打死。3D 模型用 `assets/sprites/key.png` 走图片转 3D（Meshy / Tripo）。
- **队长技能**：标记的 Key 全队透视可见，表现为模型红色描边（放大的背面 + 纯色材质 + 关闭深度测试）。
- **武器 7 把**：突击步枪、冲锋枪、霰弹枪、手枪、加特林、电击枪、信号枪，参数在第四节第 5 幕。
- **跳过黑匣子录音**：需要所有存活玩家同意。
- **空间站**：走廊宽 ≥ 6 m，房间 ≥ 12×12 m，每个房间的细节清单在第九节。
- **帧率**：Builda App 内中端手机稳定 60 帧，用烘焙光照 + 遮挡剔除。
- **屏幕不加任何滤镜**。

## 环境说明

- 运行环境是 Android 手机上的 Ubuntu（proot），没有沙箱，执行 bash 命令直接申请 `danger-full-access`。
- 本机已装 node / pnpm / python3 / git，**没有装 Unity 编辑器**。Unity 工程需要先写好脚本和配置，再在装有 Unity 的电脑上打开、打包。
- `web_search` / `web_fetch` 工具余额不足，联网用 curl；维基百科、YouTube、Fandom 连不上，百度、B 站、Bing 国内版可用。
- 产出文件给用户时，复制一份到 `/sdcard/Download/DSH-Go/`。

---
