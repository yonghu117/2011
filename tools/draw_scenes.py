#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""木星事件：空间站场景平面图 + 房间示意，用 PIL 绘制。"""
import math, random
from PIL import Image, ImageDraw, ImageFont

FONT = "/system/fonts/NotoSansCJK-Regular.ttc"
OUT = "/root/workspace/jupiter-2011/assets/concept/"

def F(sz):
    return ImageFont.truetype(FONT, sz)

# ---------- 配色 ----------
BG      = (6, 8, 12)
ROOM    = (22, 27, 36)
ROOM_HI = (34, 40, 52)
EDGE    = (90, 102, 120)
HALL    = (14, 17, 23)
TXT     = (205, 214, 228)
DIM     = (120, 132, 150)
RED     = (214, 58, 58)
AMBER   = (232, 168, 52)
CYAN    = (70, 170, 220)
GREEN   = (74, 170, 96)
PURPLE  = (150, 90, 210)

def label(d, box, text, sz=20, color=TXT):
    x0, y0, x1, y1 = box
    f = F(sz)
    w = d.textlength(text, font=f)
    d.text(((x0 + x1 - w) / 2, (y0 + y1) / 2 - sz * 0.62), text, font=f, fill=color)

def room(d, box, name, sub=None, fill=ROOM, sz=20, color=TXT):
    d.rectangle(box, fill=fill, outline=EDGE, width=3)
    label(d, box, name, sz, color)
    if sub:
        x0, y0, x1, y1 = box
        f = F(13)
        w = d.textlength(sub, font=f)
        d.text(((x0 + x1 - w) / 2, (y0 + y1) / 2 + sz * 0.45), sub, font=f, fill=DIM)

def hatch(d, box, color, step=14):
    x0, y0, x1, y1 = box
    for y in range(int(y0), int(y1), step):
        d.line([(x0, y), (x1, y)], fill=color, width=1)

# =====================================================================
# 图 1：空间站整体平面图
# =====================================================================
def floorplan():
    W, H = 1600, 1000
    img = Image.new("RGB", (W, H), BG)
    d = ImageDraw.Draw(img)
    random.seed(2011)

    d.text((50, 30), "2011 木星事件 · 空间站平面图", font=F(40), fill=TXT)
    d.text((50, 84), "五幕流程：黑匣子录音 → 抢修 → 停电修电 / 追逐 → 军械库取武器 → 逃生舱撤离", font=F(18), fill=DIM)

    # ---- 中央环形走廊 ----
    cx, cy, r = 800, 560, 330
    d.ellipse([cx - r, cy - r, cx + r, cy + r], fill=HALL, outline=EDGE, width=4)
    d.ellipse([cx - r + 90, cy - r + 90, cx + r - 90, cy + r - 90], fill=BG, outline=EDGE, width=2)
    # 走廊地板纹
    for a in range(0, 360, 6):
        rad = math.radians(a)
        d.line([(cx + (r - 90) * math.cos(rad), cy + (r - 90) * math.sin(rad)),
                (cx + r * math.cos(rad), cy + r * math.sin(rad))], fill=(28, 33, 42), width=1)
    # 走廊上的应急灯（红）
    for a in range(0, 360, 30):
        rad = math.radians(a + 15)
        px, py = cx + (r - 45) * math.cos(rad), cy + (r - 45) * math.sin(rad)
        d.ellipse([px - 5, py - 5, px + 5, py + 5], fill=RED)

    # ---- 外圈房间（角度, 宽, 名字, 副标题, 颜色）----
    rooms_def = [
        (270, 46, "驾驶舱", "黑匣子播放 · 通讯天线", CYAN),
        (315, 40, "配电室", "电力继电器 ×3 · 停电后修电", AMBER),
        (0,   40, "军械库", "封锁门 · 5 件武器", RED),
        (45,  40, "机库", "逃生舱 · 点火器 · 弹药箱", GREEN),
        (90,  40, "休息室", "氧气循环器 · 储物柜", PURPLE),
        (135, 40, "生活舱", "Darren 遇害 · 舱室", PURPLE),
        (180, 40, "通风机房", "封条 ×4 · 钥匙怪出入口", AMBER),
        (225, 46, "气闸 / 维修间", "Case 组装加特林", CYAN),
    ]
    R0 = r + 14
    for ang, wid, name, sub, col in rooms_def:
        rad = math.radians(ang)
        hx, hy = cx + R0 * math.cos(rad), cy + R0 * math.sin(rad)
        hw, hh = 95, 62
        box = [hx - hw, hy - hh, hx + hw, hy + hh]
        # 走廊到房间的连接通道
        ix, iy = cx + r * math.cos(rad), cy + r * math.sin(rad)
        d.line([(ix, iy), (hx, hy)], fill=HALL, width=44)
        d.line([(ix, iy), (hx, hy)], fill=EDGE, width=1)
        room(d, box, name, sub, fill=ROOM, sz=20)
        d.rectangle(box, outline=col, width=3)
    # 中央核心
    d.ellipse([cx - 70, cy - 70, cx + 70, cy + 70], fill=ROOM_HI, outline=EDGE, width=3)
    label(d, [cx - 70, cy - 70, cx + 70, cy + 70], "核心井", 18, DIM)
    label(d, [cx - 70, cy - 40, cx + 70, cy + 100], "通风管交汇", 12, DIM)

    # ---- 通风管网络（虚线）----
    def vent(pts):
        for i in range(len(pts) - 1):
            x0, y0 = pts[i]; x1, y1 = pts[i + 1]
            n = int(math.hypot(x1 - x0, y1 - y0) / 12)
            for k in range(0, n, 2):
                t0, t1 = k / n, (k + 1) / n
                d.line([(x0 + (x1 - x0) * t0, y0 + (y1 - y0) * t0),
                        (x0 + (x1 - x0) * t1, y0 + (y1 - y0) * t1)], fill=(120, 60, 60), width=2)
    for ang in (315, 180, 90, 0):
        rad = math.radians(ang)
        vent([(cx, cy), (cx + (R0 + 40) * math.cos(rad), cy + (R0 + 40) * math.sin(rad))])


    # ---- 图例 ----
    lx, ly = 50, 950
    d.text((lx, ly - 34), "图例", font=F(18), fill=TXT)
    d.rectangle([lx, ly, lx + 26, ly + 14], fill=ROOM, outline=EDGE)
    d.text((lx + 34, ly - 3), "房间", font=F(15), fill=DIM)
    d.rectangle([lx + 110, ly, lx + 136, ly + 14], fill=HALL, outline=EDGE)
    d.text((lx + 144, ly - 3), "走廊", font=F(15), fill=DIM)
    d.ellipse([lx + 220, ly, lx + 240, ly + 14], fill=None, outline=RED, width=2)
    d.text((lx + 248, ly - 3), "应急灯", font=F(15), fill=DIM)
    vent([(lx + 330, ly + 7), (lx + 400, ly + 7)])
    d.text((lx + 410, ly - 3), "通风管（钥匙怪通路）", font=F(15), fill=DIM)

    img.save(OUT + "station_floorplan.png")

# =====================================================================
# 图 2：各房间概念图（4 联）
# =====================================================================
def corridor_scene(d, box, dark=False):
    x0, y0, x1, y1 = box
    w, h = x1 - x0, y1 - y0
    # 单点透视走廊
    vx, vy = x0 + w / 2, y0 + h * 0.52
    L = (x0, y0); R = (x1, y0); LB = (x0, y1); RB = (x1, y1)
    d.rectangle(box, fill=(8, 10, 14))
    # 后墙
    bw, bh = 90, 70
    d.rectangle([vx - bw, vy - bh, vx + bw, vy + bh], fill=(30, 34, 42) if not dark else (16, 18, 22), outline=EDGE)
    # 地板
    d.polygon([LB, RB, (vx + bw, vy + bh), (vx - bw, vy + bh)], fill=(26, 29, 36))
    # 天花板
    d.polygon([L, R, (vx + bw, vy - bh), (vx - bw, vy - bh)], fill=(18, 20, 26))
    # 侧墙
    d.polygon([L, LB, (vx - bw, vy + bh), (vx - bw, vy - bh)], fill=(30, 34, 44))
    d.polygon([R, RB, (vx + bw, vy + bh), (vx + bw, vy - bh)], fill=(26, 30, 38))
    # 地板线
    for i in range(1, 9):
        t = (i / 9) ** 2
        yy = y1 - (y1 - (vy + bh)) * t
        d.line([(x0 + (vx - bw - x0) * t, yy), (x1 - (x1 - vx - bw) * t, yy)], fill=(40, 44, 54))
    for i in range(1, 6):
        t = i / 6
        d.line([(x0 + (vx - bw - x0) * t, y1 - (y1 - vy - bh) * t),
                (x0 + (vx - bw - x0) * t, y0 + (vy - bh - y0) * t)], fill=(44, 48, 58))
        d.line([(x1 - (x1 - vx - bw) * t, y1 - (y1 - vy - bh) * t),
                (x1 - (x1 - vx - bw) * t, y0 + (vy - bh - y0) * t)], fill=(40, 44, 54))
    # 天花板灯条
    for i in range(1, 7):
        t = (i / 7) ** 2
        yy = y0 + (vy - bh - y0) * t
        half = 60 * (1 - t) + 8
        col = (200, 210, 220) if not dark else (60, 30, 30)
        d.rectangle([vx - half, yy - 4, vx + half, yy + 4], fill=col)
        if not dark:
            d.rectangle([vx - half + 6, yy + 4, vx + half - 6, yy + 14], fill=(70, 78, 90))
    # 应急灯
    for sx, t in ((x0, 0.25), (x0, 0.6), (x1, 0.25), (x1, 0.6)):
        px = sx + ((vx - bw - x0) * t if sx == x0 else -(x1 - vx - bw) * t)
        py = y0 + (vy - bh - y0) * t + 60 * (1 - t)
        d.ellipse([px - 6, py - 6, px + 6, py + 6], fill=RED if dark else (120, 40, 40))
    # 门框
    d.rectangle([vx - 30, vy - 46, vx + 30, vy + 46], outline=EDGE, width=3)

def power_room(d, box):
    x0, y0, x1, y1 = box
    d.rectangle(box, fill=(9, 11, 15))
    # 地板格
    for x in range(x0, x1, 28):
        d.line([(x, y0), (x, y1)], fill=(16, 19, 24))
    for y in range(y0, y1, 28):
        d.line([(x0, y), (x1, y)], fill=(16, 19, 24))
    # 三台配电柜
    for i, x in enumerate((x0 + 60, x0 + 220, x0 + 380)):
        d.rectangle([x, y0 + 90, x + 120, y1 - 40], fill=(40, 44, 54), outline=EDGE, width=2)
        d.rectangle([x + 10, y0 + 104, x + 110, y0 + 160], fill=(20, 22, 28))
        for r_ in range(4):
            for c_ in range(6):
                on = (r_ * 7 + c_ * 3 + i) % 5 != 0
                col = GREEN if on else (40, 44, 50)
                if i == 1 and r_ == 1: col = RED
                d.rectangle([x + 16 + c_ * 15, y0 + 110 + r_ * 12, x + 24 + c_ * 15, y0 + 118 + r_ * 12], fill=col)
        # 柜门警示条
        for k in range(0, 100, 20):
            d.polygon([(x + 10 + k, y1 - 50), (x + 20 + k, y1 - 50), (x + 12 + k, y1 - 40), (x + 2 + k, y1 - 40)], fill=AMBER)
    # 天花板电缆槽
    d.rectangle([x0, y0, x1, y0 + 30], fill=(24, 27, 34))
    for k in range(0, int(x1 - x0), 18):
        d.line([(x0 + k, y0 + 8), (x0 + k + 8, y0 + 22)], fill=(60, 64, 74))
    # 电缆
    for i, col in enumerate((RED, AMBER, CYAN)):
        pts = [(x0 + 40 + i * 30, y0 + 30), (x0 + 120 + i * 40, y0 + 70), (x0 + 60 + i * 60, y1 - 10)]
        d.line(pts, fill=col, width=3)
    # 继电器高亮（任务点）
    for x in (x0 + 120, x0 + 280, x0 + 440):
        d.ellipse([x - 10, y0 + 176, x + 10, y0 + 196], outline=AMBER, width=3)
    # 应急灯
    d.rectangle([x0 + 20, y0 + 40, x0 + 50, y0 + 50], fill=RED)

def lounge(d, box):
    x0, y0, x1, y1 = box
    d.rectangle(box, fill=(10, 12, 16))
    # 舷窗：木星
    wx, wy, wr = x0 + (x1 - x0) * 0.5, y0 + 110, 70
    d.rectangle([wx - 230, wy - 80, wx + 230, wy + 80], fill=(5, 6, 9), outline=EDGE, width=3)
    d.ellipse([wx - wr, wy - wr, wx + wr, wy + wr], fill=(196, 150, 96))
    for i, yy in enumerate((-40, -18, 10, 34)):
        d.rectangle([wx - wr, wy + yy, wx + wr, wy + yy + (9 if i % 2 == 0 else 12)], fill=(170, 118, 70))
    d.ellipse([wx + 20, wy + 12, wx + 50, wy + 26], fill=(150, 80, 50))  # 大红斑
    d.ellipse([wx - wr, wy - wr, wx + wr, wy + wr], outline=(230, 200, 160), width=2)
    # 星点
    random.seed(7)
    for _ in range(60):
        sx, sy = random.randint(x0 + 10, x1 - 10), random.randint(y0 + 10, y0 + 200)
        if abs(sx - wx) < 235 and abs(sy - wy) < 85: continue
        d.point((sx, sy), fill=(200, 210, 230))
    # 长椅 / 桌子
    d.rectangle([x0 + 40, y1 - 150, x0 + 260, y1 - 110], fill=(52, 56, 66), outline=EDGE)
    d.rectangle([x0 + 60, y1 - 110, x0 + 80, y1 - 60], fill=(36, 40, 48))
    d.rectangle([x0 + 220, y1 - 110, x0 + 240, y1 - 60], fill=(36, 40, 48))
    d.ellipse([x1 - 190, y1 - 170, x1 - 60, y1 - 70], fill=(52, 56, 66), outline=EDGE)
    d.rectangle([x1 - 132, y1 - 70, x1 - 118, y1 - 30], fill=(36, 40, 48))
    # 储物柜（躲藏点）
    for i in range(4):
        cx_ = x0 + 30 + i * 46
        d.rectangle([cx_, y1 - 300, cx_ + 38, y1 - 180], fill=(44, 48, 58), outline=EDGE)
        d.rectangle([cx_ + 28, y1 - 245, cx_ + 33, y1 - 230], fill=(90, 96, 108))
    d.text((x0 + 30, y1 - 322), "储物柜（躲藏）", font=F(12), fill=DIM)
    # 氧气循环器
    ox = x1 - 140
    d.rectangle([ox, y0 + 40, ox + 90, y0 + 130], fill=(50, 56, 66), outline=EDGE, width=2)
    d.ellipse([ox + 20, y0 + 60, ox + 70, y0 + 110], outline=CYAN, width=3)
    d.ellipse([ox + 34, y0 + 74, ox + 56, y0 + 96], fill=CYAN)
    d.text((ox - 10, y0 + 136), "氧气循环器", font=F(12), fill=CYAN)

def armory(d, box):
    x0, y0, x1, y1 = box
    d.rectangle(box, fill=(10, 11, 15))
    # 封锁门
    dx = x0 + (x1 - x0) * 0.5
    d.rectangle([dx - 120, y0 + 30, dx + 120, y1 - 30], fill=(28, 30, 36), outline=RED, width=4)
    for k in range(-110, 110, 24):
        d.line([(dx + k, y0 + 40), (dx + k, y1 - 40)], fill=(40, 42, 50))
    d.rectangle([dx - 14, y0 + (y1 - y0) / 2 - 14, dx + 14, y0 + (y1 - y0) / 2 + 14], fill=RED)
    d.text((dx - 90, y0 + 40), "军械库 封锁门", font=F(16), fill=(230, 120, 120))
    # 门上的指示：需 2 人同时解锁
    d.text((dx - 104, y1 - 62), "需 2 人同时解锁", font=F(13), fill=DIM)
    # 两侧武器架
    for side, sx in (("l", x0 + 20), ("r", x1 - 140)):
        d.rectangle([sx, y0 + 60, sx + 120, y1 - 60], fill=(36, 40, 48), outline=EDGE)
        for k in range(3):
            yy = y0 + 80 + k * 60
            d.rectangle([sx + 8, yy + 40, sx + 112, yy + 46], fill=(60, 64, 74))
    # 武器剪影（左架）
    def gun(x, y, L, col=(200, 205, 215)):
        d.rectangle([x, y, x + L, y + 10], fill=col); d.rectangle([x + L * 0.7, y - 6, x + L * 0.8, y], fill=col)
        d.rectangle([x + L * 0.3, y + 10, x + L * 0.4, y + 26], fill=col)
    gun(x0 + 30, y0 + 96, 90); gun(x0 + 30, y0 + 156, 70, (220, 160, 80)); gun(x0 + 30, y0 + 216, 80, (120, 190, 230))
    gun(x1 - 130, y0 + 96, 90); gun(x1 - 130, y0 + 156, 60, (210, 90, 90))

def hangar(d, box):
    x0, y0, x1, y1 = box
    d.rectangle(box, fill=(8, 10, 14))
    px, py = x0 + (x1 - x0) / 2, y0 + (y1 - y0) / 2 + 20
    # 观景窗（木星裁剪在窗内）
    wx0, wy0, wx1, wy1 = x0 + 60, y0 + 20, x1 - 60, y1 - 20
    d.rectangle([wx0, wy0, wx1, wy1], fill=(5, 6, 9), outline=EDGE, width=3)
    ww, wh = int(wx1 - wx0), int(wy1 - wy0)
    jup = Image.new("RGB", (ww, wh), (5, 6, 9))
    jd = ImageDraw.Draw(jup)
    cx_, cy_ = ww / 2, wh / 2
    jd.ellipse([cx_ - 150, cy_ - 150, cx_ + 150, cy_ + 150], fill=(196, 150, 96))
    for yy, hh in ((-110, 14), (-70, 18), (-20, 12), (30, 16), (80, 12)):
        jd.rectangle([0, cy_ + yy, ww, cy_ + yy + hh], fill=(170, 118, 70))
    jd.ellipse([cx_ - 150, cy_ - 150, cx_ + 150, cy_ + 150], outline=(230, 200, 160), width=2)
    jd.ellipse([cx_ + 40, cy_ + 20, cx_ + 90, cy_ + 40], fill=(150, 80, 50))
    random.seed(7)
    for _ in range(120):
        sx, sy = random.randint(0, ww - 1), random.randint(0, wh - 1)
        if (sx - cx_) ** 2 + (sy - cy_) ** 2 < 165 ** 2:
            continue
        jd.point((sx, sy), fill=(200, 210, 230))
    d._image.paste(jup, (int(wx0), int(wy0)))
    # 逃生舱
    d.polygon([(px, py - 110), (px + 80, py - 10), (px + 60, py + 90), (px - 60, py + 90), (px - 80, py - 10)], fill=(190, 196, 206), outline=(230, 234, 240))
    d.ellipse([px - 26, py - 70, px + 26, py - 18], fill=(20, 30, 50), outline=(120, 180, 230), width=3)
    d.rectangle([px - 40, py + 40, px + 40, py + 56], fill=(80, 86, 96))
    d.text((px - 30, py + 100), "逃生舱", font=F(16), fill=(220, 228, 236))
    # 弹药箱
    for i in range(3):
        bx = x0 + 30 + i * 46
        d.rectangle([bx, y1 - 70, bx + 36, y1 - 34], fill=(70, 76, 50), outline=(120, 128, 90))
        d.rectangle([bx + 10, y1 - 70, bx + 26, y1 - 62], fill=(160, 168, 110))
    d.text((x0 + 30, y1 - 92), "弹药补给箱", font=F(12), fill=DIM)
    # 点火器
    d.rectangle([x1 - 100, y1 - 130, x1 - 40, y1 - 40], fill=(60, 56, 50), outline=AMBER, width=2)
    d.ellipse([x1 - 84, y1 - 112, x1 - 56, y1 - 84], outline=AMBER, width=3)
    d.text((x1 - 112, y1 - 150), "点火器", font=F(12), fill=AMBER)

def vent_room(d, box):
    x0, y0, x1, y1 = box
    d.rectangle(box, fill=(9, 11, 15))
    # 大型管道
    for i, yy in enumerate((y0 + 60, y0 + 130, y0 + 200)):
        d.rectangle([x0, yy, x1, yy + 44], fill=(44, 48, 58), outline=EDGE)
        for x in range(x0 + 30, x1, 80):
            d.rectangle([x, yy - 4, x + 10, yy + 48], fill=(70, 76, 88))
    # 地面格栅
    for x in range(x0, x1, 16):
        d.line([(x, y1 - 90), (x, y1)], fill=(30, 34, 42))
    d.rectangle([x0, y1 - 96, x1, y1 - 90], fill=EDGE)
    # 通风口（钥匙怪出口）
    for i, vx in enumerate((x0 + 90, x0 + 250, x0 + 410)):
        d.rectangle([vx, y1 - 170, vx + 70, y1 - 110], fill=(6, 6, 8), outline=(120, 60, 60), width=3)
        for k in range(0, 70, 10):
            d.line([(vx + k, y1 - 170), (vx + k, y1 - 110)], fill=(40, 30, 30))
        d.text((vx + 4, y1 - 192), "通风口", font=F(12), fill=(200, 110, 110))
    # 风扇
    fx, fy = x0 + (x1 - x0) / 2, y0 + 170
    d.ellipse([fx - 50, fy - 50, fx + 50, fy + 50], fill=(14, 16, 20), outline=EDGE, width=3)
    for a in range(0, 360, 120):
        rad = math.radians(a)
        d.polygon([(fx, fy), (fx + 44 * math.cos(rad - 0.3), fy + 44 * math.sin(rad - 0.3)),
                   (fx + 44 * math.cos(rad + 0.3), fy + 44 * math.sin(rad + 0.3))], fill=(90, 96, 108))
    d.ellipse([fx - 8, fy - 8, fx + 8, fy + 8], fill=(140, 146, 158))

def room_grid():
    tiles = [
        ("走廊", "单点透视 · 应急红灯 · 无滤镜", corridor_scene),
        ("走廊（停电）", "全黑 + 应急灯 · 钥匙怪出现", lambda d, b: corridor_scene(d, b, dark=True)),
        ("配电室", "3 台配电柜 · 修电小游戏", power_room),
        ("休息室", "舷窗木星 · 储物柜 · 氧气循环器", lounge),
        ("军械库", "封锁门 · 武器架", armory),
        ("机库", "逃生舱 · 弹药箱 · 点火器", hangar),
    ]
    tw, th = 640, 420
    W, H = tw * 3 + 80, th * 2 + 140
    img = Image.new("RGB", (W, H), BG)
    d = ImageDraw.Draw(img)
    d.text((40, 26), "空间站场景概念图（6 个主要场景）", font=F(34), fill=TXT)
    d.text((40, 76), "风格：低照度、冷色金属、红色应急灯；游戏内不加屏幕滤镜", font=F(17), fill=DIM)
    for i, (name, sub, fn) in enumerate(tiles):
        col, row = i % 3, i // 3
        x = 40 + col * (tw + 20); y = 120 + row * (th + 60)
        box = [x, y, x + tw, y + th - 50]
        fn(d, box)
        d.rectangle(box, outline=EDGE, width=2)
        d.text((x, y + th - 44), name, font=F(22), fill=TXT)
        d.text((x + d.textlength(name, font=F(22)) + 16, y + th - 38), sub, font=F(14), fill=DIM)
    img.save(OUT + "rooms_concept.png")

# =====================================================================
# 图 3：钥匙怪（Kies）设定图
# =====================================================================
def kies():
    W, H = 1400, 760
    img = Image.new("RGB", (W, H), BG)
    d = ImageDraw.Draw(img)
    d.text((50, 28), "钥匙怪 Kies · 设定图", font=F(36), fill=TXT)
    d.text((50, 78), "红色木质实体 · 漂浮移动（一上一下）· 头顶血条 · 可被击杀", font=F(18), fill=DIM)

    def draw_kies(cx, cy, s, bob=0, hp=1.0, glow=True):
        cy += bob
        # 拖影 / 光晕
        for k in range(5, 0, -1):
            r_ = 70 * s * k / 5
            d.ellipse([cx - r_, cy - 20 * s - r_, cx + r_, cy - 20 * s + r_], fill=(40 + k * 2, 10, 10))
        # 身体：不规则木质块
        body = [(cx, cy - 80 * s), (cx + 40 * s, cy - 60 * s), (cx + 50 * s, cy - 10 * s), (cx + 30 * s, cy + 30 * s),
                (cx - 30 * s, cy + 30 * s), (cx - 52 * s, cy - 12 * s), (cx - 40 * s, cy - 60 * s)]
        d.polygon(body, fill=(150, 36, 30), outline=(210, 70, 60))
        # 木纹
        random.seed(int(cx))
        for _ in range(10):
            y = cy - 70 * s + random.random() * 95 * s
            d.line([(cx - 40 * s, y), (cx + 40 * s, y + random.uniform(-6, 6) * s)], fill=(110, 24, 20), width=2)
        # 面部：黑洞 + 钥匙状裂口
        d.ellipse([cx - 30 * s, cy - 55 * s, cx - 6 * s, cy - 30 * s], fill=(0, 0, 0))
        d.ellipse([cx + 8 * s, cy - 55 * s, cx + 32 * s, cy - 30 * s], fill=(0, 0, 0))
        d.ellipse([cx - 25 * s, cy - 50 * s, cx - 16 * s, cy - 41 * s], fill=(255, 80, 60))
        d.ellipse([cx + 14 * s, cy - 50 * s, cx + 23 * s, cy - 41 * s], fill=(255, 80, 60))
        # 嘴：钥匙孔形
        d.ellipse([cx - 12 * s, cy - 20 * s, cx + 12 * s, cy + 4 * s], fill=(0, 0, 0))
        d.polygon([(cx - 5 * s, cy), (cx + 5 * s, cy), (cx + 9 * s, cy + 22 * s), (cx - 9 * s, cy + 22 * s)], fill=(0, 0, 0))
        # 悬浮碎片
        for k in range(6):
            a = k * 1.05 + 0.3
            px, py = cx + 75 * s * math.cos(a), cy - 20 * s + 45 * s * math.sin(a)
            d.rectangle([px - 6 * s, py - 4 * s, px + 6 * s, py + 4 * s], fill=(120, 30, 26))
        # 血条
        bx0, bx1, by = cx - 60 * s, cx + 60 * s, cy - 112 * s
        d.rectangle([bx0 - 2, by - 2, bx1 + 2, by + 12], fill=(0, 0, 0), outline=(200, 200, 210))
        d.rectangle([bx0, by, bx0 + (bx1 - bx0) * hp, by + 10], fill=(220, 40, 40) if hp > 0.3 else (240, 160, 40))
        d.text((bx0, by - 20), "Kies", font=F(max(12, int(14 * s))), fill=(230, 220, 220))

    draw_kies(300, 300, 1.0, bob=-25, hp=1.0)
    draw_kies(300, 300, 0.55, bob=0, hp=1.0)  # 中间小号
    # 三个高度，表示一上一下
    for i, (x, b) in enumerate(((720, -28), (960, 0), (1200, 28))):
        draw_kies(x, 300, 0.8, bob=b, hp=(1.0, 0.6, 0.25)[i])
        d.text((x - 20, 420), f"bob {b:+d}px", font=F(14), fill=DIM)
    # 地面阴影随高度变化
    for x, b in ((720, -28), (960, 0), (1200, 28)):
        sw = 70 - abs(b) * 1.2
        d.ellipse([x - sw, 455, x + sw, 470], fill=(30, 30, 36))
    # 说明文字
    notes = [
        "移动：悬浮前进，无脚步声，上下浮动（约 ±30px，1.2 秒一个周期）",
        "速度：比玩家慢走快、比冲刺慢；听声辨位，敲击 / 修东西的声音会引来它们",
        "血量：普通 100 / 精英 300；血条常驻头顶，被击中时闪白并显示伤害数字",
        "死亡：碎成木块掉落，不再复活；装死 2 秒后可能突袭",
        "出没：通风口刷出；追逐战阶段玩家无武器，只能跑或躲",
    ]
    for i, n in enumerate(notes):
        d.text((50, 520 + i * 36), f"• {n}", font=F(18), fill=(205, 214, 228))
    img.save(OUT + "kies_design.png")

if __name__ == "__main__":
    import os
    os.makedirs(OUT, exist_ok=True)
    floorplan(); room_grid(); kies()
    print("ok")
