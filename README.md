# 《2011 木星事件：黑匣子》(Jupiter Incident 2011: Black Box)

5 人联机第一人称 3D 恐怖射击游戏。Unity WebGL 客户端 + Builda Online 权威 Room（Rust）+ Builda 平台发布。

本工程已生成**完整可交付源码**：Unity C# 客户端、Rust Room 服务端、发布/联机配置、编辑器打包脚本。由于本机（Android proot Ubuntu）未安装 Unity 编辑器与 Rust 工具链，**打包与编译需在装有 Unity 2022.3 LTS（含 WebGL Build Support）和 Rust 的电脑上执行**。

## 目录结构

```
Assets/                    Unity 工程（Scripts/、Editor/、Resources/、WebGLTemplates/、Builda/）
reference-assets/          原 assets/ 概念图与立绘（已重命名，避免与 Unity 的 Assets/ 在 Windows/手机大小写冲突）
server/rooms/jupiter-2011/ Rust Room（Cargo.toml + src/lib.rs + src/bin/local.rs）
builda.publish.json        发布清单（标题/分类/竖屏横屏/排行榜）
builda.online.json         联机配置（Pool 5 人、Bot 补位、迁移恢复声明）
builda.room.local.json     本地 Mock 场景
tools/subset_font.py       CJK 字体子集脚本
GAME_PROMPT.md             原始设计指令（310 行，13 章）
```

## 一、联机方案（Multiplayer Plan）

- **客户端引擎**：Unity（`com.cysj.online` UPM 0.27.2，证据：`ProjectSettings/ProjectVersion.txt` + `Assets/`）。
- **Room 语言**：Rust（`cysj-room-sdk` 0.27.0，证据：GAME_PROMPT「Room 推荐 Rust」）。
- **玩法类型**：单局固定 5 人合作 PvE，结算后回到大厅重新匹配 → **Pool** 模式。
- **matchKey**：`jupiter-2011`，`mode=pool`，`teamCount=1 × teamSize=5`，`publicMatchmaking=true`，`confirmTimeoutSeconds=30`。
- **Bot 补位**：`botPolicy` 启用，`minimumHumanPlayers=1`、`maximumBotRatio=0.8`、`defaultFillAfterSeconds=60`（对应「等待 60 秒由 AI 补位」）。
- **房间聊天**：默认加入（Room 全房聊天，`team_id=0`）。
- **信任模型（已注明篡改风险）**：移动为客户端上报、Room 做边界 + 速度校验后转发；Key 移动/AI、伤害、死亡、血量、任务顺序、断电步骤、倒计时、20 题答案与结算全部由 Room 权威计算。休闲合作向，不做强反作弊。
- **联机兼容版本**：`onlineCompatibilityRevision=1`（首版）。

## 二、Room 权威逻辑（Rust）

`server/rooms/jupiter-2011/src/lib.rs` 实现完整 8 阶段状态机：

`大厅(0) → 黑匣子录音(1，90s，可全员投票跳过) → 选职业(2，先选先得) → 地球发射场(3) → 空间站任务(4，换磁带/气瓶/重启反应堆/口令/保险丝) → 断电修电(5，3 电闸+保险丝) → 拿武器守卫(6，60s) → 撤离(7，20 题+240s) → 结算(8)`

- Key：黄铜钥匙怪物，Room 权威模拟追击/攻击/血量/精英(300HP)/眩晕/队长标记(20s 透视)。
- 7 把武器参数（伤害/射速/弹匣/射程）与 4 档难度（血量/弹药/Key 速度/Key 血量）均已实现。
- 20 题撤离小游戏答案由 Room 用 `random_u64()` 生成种子，客户端与 Room 用同一 xorshift64* 派生答案并校验。
- 结算唯一、掉线按同意计、倒地 5s 扶起、全灭/超时失败、末位离开后定时 `disconnect("game_completed")`。

## 三、客户端要点（Unity C#）

- `JupiterBootstrap` 通过 `[RuntimeInitializeOnLoadMethod]` 无场景自举，构建全部子系统 + 程序化空间站（中央环形走廊周长≥150m、8 个房间≥12×12m、地球发射场）——**无需手摆场景**。
- `BuildaSDK.RuntimeReady()` 于首帧调用；`whoami`/`getRoleInfo`/`UnityWebRequestTexture` 加载头像贴方块人椭圆头。
- 队长标记：Key 身后放大纯红 Quad（近似「红色描边」，全队可见）。
- 屏幕不加任何滤镜；恐怖氛围靠低照度 + 红色应急光 + 音效。

## 四、打包 / 发布（在 Unity 电脑上）

1. `pip install fonttools && python3 tools/subset_font.py --source <你的CJK字体>`
2. 用 Unity 2022.3 LTS 打开项目根目录，等导入完成。
3. 菜单 `Builda → 1. Apply WebGL Settings`（模板=Builda、Brotli+Fallback、实例化变体 Keep All）。
4. 菜单 `Builda → 2. Create Scene`（生成空场景并加入 Build Settings）。
5. 菜单 `Builda → 3. Build WebGL Zip`（产物 `builds/jupiter-2011-webgl.zip`，index.html 在 zip 根）。
6. 项目根运行：`./.builda-agent/builda auth`，然后 `./.builda-agent/builda publish builds/jupiter-2011-webgl.zip`。
7. Room 部署（首次/改协议时）：`./.builda-online/bin/builda-online deploy server/rooms/jupiter-2011 builda.online.json`。
8. 在 Builda App 待发布区试玩、提审、发布。

## 五、本地联机验证（Rust Mock，需 Rust 工具链）

```bash
cd server/rooms/jupiter-2011
cargo run --features local-mock --bin local -- \
  --scenario ../../builda.room.local.json \
  --online-config ../../builda.online.json
```

- 用两个 `local:<player-id>` 身份分别连 `ws://127.0.0.1:7350/ws`，验证加入/状态/消息/tick/掉线/离开。
- 健康检查 `http://127.0.0.1:7350/health`（开局 `active_rooms=0`，末位离开后回到该状态，下一局 `room_generation` 递增）。
- WASM 构建预检：`rustup target add wasm32-wasip2 && cargo build --target wasm32-wasip2 --release`（本地产物不上传）。

> 本地 Mock 只验证用户 Room 源码在公开契约下行为正确，不证明在线匹配/公网 Room WSS/容量/隔离。

## 六、验收标准对应关系

GAME_PROMPT 第十三节全部条目均有实现落点：跳过投票(黑匣子)、宽大空间站(StationBuilder)、难度4档(Room+UI)、头像昵称(身份系统)、完整流程(Room 状态机)、5 任务+断电修电+守卫+撤离(20题)、平板 HUD+红底大字(UIRoot)、Key 悬浮+血条+可击杀(KeyMonster/Room)、队长描边(MarkKey)、7 枪(WeaponController)、撤离 1 人解 20 题(Room+MinigameController)、第一人称方块人(RobloxAvatar)、无滤镜、通过 builda check/sdk check。

## 七、尚未完成（需要你的环境）

- **Unity 打包**：本机无 Unity，需在装有 Unity 2022.3 LTS + WebGL 模块的机器上执行第四节。
- **Rust 编译**：本机无 Cargo/rustup，Room 未本地编译验证（`cargo check --features local-mock` 待跑）。
- **Builda 授权**：`builda auth` 需登录 Builda 账号绑定游戏后才有 `gameId`，才能 `publish` 与 `deploy`。
- **字体**：默认用内置字体；完整 CJK 渲染需运行 `subset_font.py` 并放置 `Assets/Resources/game_font.ttf`。
- **Key 3D 模型**：立绘已入 `Assets/Resources/key.png`，正式版可用 Meshy/Tripo 图片转 3D 替换程序化模型。
