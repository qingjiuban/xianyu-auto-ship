#!/usr/bin/env python3.11
# -*- coding: utf-8 -*-
"""
闲鱼自动发货系统 · 精简版
FastAPI + SQLite。Redis 仅用于跨进程发货锁（不可用自动降级为进程内锁）。
核心：自动回复（关键词/默认）、自动发货（卡密/固定内容）、幂等保护、全程留痕。
"""
import os
import re
import json
import time
import hmac
import random
import hashlib
import secrets
import sqlite3
import threading
from datetime import datetime, timedelta
from contextlib import contextmanager

from fastapi import FastAPI, HTTPException, Request, UploadFile, File
from fastapi.staticfiles import StaticFiles
from fastapi.responses import FileResponse, JSONResponse
from pydantic import BaseModel
from typing import Optional, List

try:
    import redis_lock   # 跨进程发货锁（Redis 不可用时内部自动降级）
except Exception as _e:
    redis_lock = None
    print(f"[warn] redis_lock 加载失败，发货仅用进程内锁：{_e}")

BASE = os.path.dirname(os.path.abspath(__file__))
DB = os.path.join(BASE, "data.db")
STATIC = os.path.join(BASE, "static")
LOCK = threading.Lock()

# 各账号最近一次发货时间，用于拉开连续发货的间隔（避免机器人特征）
_LAST_SHIP = {}
_LAST_SHIP_LOCK = threading.Lock()

app = FastAPI(title="闲鱼自动发货系统", version="1.0.0")


# ---------------- 数据库 ----------------
def db():
    conn = sqlite3.connect(DB, timeout=10)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL")
    return conn


@contextmanager
def tx():
    conn = db()
    try:
        yield conn
        conn.commit()
    finally:
        conn.close()


def now():
    return datetime.now().strftime("%Y-%m-%d %H:%M:%S")


def init_db():
    with tx() as c:
        c.executescript("""
        CREATE TABLE IF NOT EXISTS products(
          id INTEGER PRIMARY KEY AUTOINCREMENT,
          name TEXT NOT NULL, price REAL DEFAULT 0, spec TEXT DEFAULT '',
          delivery_type TEXT DEFAULT 'code',   -- code=卡密 / fixed=固定内容 / card=绑定卡券
          delivery_content TEXT DEFAULT '',     -- fixed 模式的内容
          card_group TEXT DEFAULT '',           -- code 模式对应的卡密分组
          card_id INTEGER DEFAULT 0,            -- card 模式绑定的卡券ID（优先于分组）
          auto_ship INTEGER DEFAULT 1,          -- 该商品是否自动发货
          auto_confirm INTEGER DEFAULT 1,       -- 该商品发货后是否自动点平台「已发货」
          auto_rate INTEGER DEFAULT 0,          -- 该商品发货后是否自动评价买家
          only_card INTEGER DEFAULT 0,          -- 该商品只发卡券、不点平台发货
          multi_quantity_delivery INTEGER DEFAULT 0, -- 多数量发货：买家拍 N 件取 N 张卡券（仅卡密类型生效）
          delay_min INTEGER DEFAULT 0,          -- 发货延迟下限（秒）
          delay_max INTEGER DEFAULT 0,          -- 发货延迟上限（秒）
          status TEXT DEFAULT 'on', created_at TEXT, owner_id INTEGER,
          updated_at TEXT DEFAULT ''
        );
        CREATE TABLE IF NOT EXISTS card_groups(
          id INTEGER PRIMARY KEY AUTOINCREMENT,
          name TEXT NOT NULL,                   -- 分组名（商品按名字关联）
          text_template TEXT DEFAULT '',        -- 发货话术：每条卡密都会带上，{card} 为卡密占位符
          remark TEXT DEFAULT '',               -- 备注
          created_at TEXT, owner_id INTEGER
        );
        CREATE TABLE IF NOT EXISTS cards(
          id INTEGER PRIMARY KEY AUTOINCREMENT,
          name TEXT DEFAULT '',                 -- 卡券名称
          group_name TEXT NOT NULL,             -- 分组（同一分组共享库存）
          type TEXT DEFAULT 'code',             -- code=卡密(有数量) / text=纯文字 / image=图片 / rich=图文
          code TEXT DEFAULT '',                 -- code 类型的一条卡密（全文本，发一条少一条）
          content TEXT DEFAULT '',              -- 文字内容（text/rich）
          text_template TEXT DEFAULT '',        -- 单条/单批话术，留空则用分组话术
          images TEXT DEFAULT '[]',             -- 图片地址 JSON 数组（image/rich，最多 2 张）
          status TEXT DEFAULT 'unused', order_no TEXT DEFAULT '',
          used_at TEXT DEFAULT '', created_at TEXT, owner_id INTEGER,
          item_id TEXT DEFAULT '',              -- 可选：直接绑定商品
          delay_seconds INTEGER DEFAULT 0,      -- 该卡券的额外延迟（秒）
          only_card INTEGER DEFAULT 0,          -- 只发卡券、不点平台发货
          use_no_logistics_form INTEGER DEFAULT 0, -- 纯文字卡券：填到闲鱼「无需邮寄凭证」tradeText，不再发私聊
          enabled INTEGER DEFAULT 1             -- 是否启用
        );
        CREATE TABLE IF NOT EXISTS rate_texts(
          id INTEGER PRIMARY KEY AUTOINCREMENT,
          content TEXT NOT NULL DEFAULT '',      -- 一条评价（单行，≤200 字）
          enabled INTEGER DEFAULT 1,             -- 是否参与随机
          used_count INTEGER DEFAULT 0,          -- 被抽中发送的次数
          created_at TEXT, owner_id INTEGER
        );
        CREATE TABLE IF NOT EXISTS keywords(
          id INTEGER PRIMARY KEY AUTOINCREMENT,
          keyword TEXT NOT NULL, reply TEXT NOT NULL,
          match_type TEXT DEFAULT 'contains',   -- exact / contains
          status TEXT DEFAULT 'on', priority INTEGER DEFAULT 0,
          created_at TEXT, owner_id INTEGER
        );
        CREATE TABLE IF NOT EXISTS orders(
          id INTEGER PRIMARY KEY AUTOINCREMENT,
          order_no TEXT NOT NULL UNIQUE, buyer TEXT DEFAULT '',
          product_id INTEGER, product_name TEXT DEFAULT '', price REAL DEFAULT 0,
          status TEXT DEFAULT 'pending',        -- pending / card_sent / shipped / cancelled
          delivery_content TEXT DEFAULT '', source TEXT DEFAULT 'manual',
          created_at TEXT, shipped_at TEXT, owner_id INTEGER,
          item_id TEXT DEFAULT '', account_id INTEGER DEFAULT 0,
          trade_id TEXT DEFAULT '', buyer_id TEXT DEFAULT '',
          is_rated INTEGER DEFAULT 0,
          ship_mode TEXT DEFAULT '',            -- auto=已点平台发货 / card_only=仅发卡券 / manual=手动
          card_id INTEGER DEFAULT 0, delivery_fail TEXT DEFAULT '',
          quantity INTEGER DEFAULT 1            -- 买家拍下的件数（多数量发货依据）
        );
        CREATE TABLE IF NOT EXISTS messages(
          id INTEGER PRIMARY KEY AUTOINCREMENT,
          session_id TEXT DEFAULT '', buyer TEXT DEFAULT '',
          direction TEXT DEFAULT 'in',          -- in=买家 / out=卖家
          content TEXT DEFAULT '', reply_type TEXT DEFAULT '',
          created_at TEXT, owner_id INTEGER
        );
        CREATE TABLE IF NOT EXISTS logs(
          id INTEGER PRIMARY KEY AUTOINCREMENT,
          type TEXT DEFAULT '', level TEXT DEFAULT 'info',
          message TEXT DEFAULT '', created_at TEXT, owner_id INTEGER
        );
        CREATE TABLE IF NOT EXISTS settings(key TEXT, value TEXT, owner_id INTEGER, PRIMARY KEY(key, owner_id));
        CREATE TABLE IF NOT EXISTS users(
          id INTEGER PRIMARY KEY AUTOINCREMENT,
          username TEXT UNIQUE NOT NULL,
          pass_hash TEXT NOT NULL,
          is_admin INTEGER DEFAULT 0,
          enabled INTEGER DEFAULT 1,
          created_at TEXT
        );
        CREATE TABLE IF NOT EXISTS sessions(
          token TEXT PRIMARY KEY, user_id INTEGER,
          expires_at TEXT, created_at TEXT
        );
        CREATE TABLE IF NOT EXISTS xianyu_accounts(
          id INTEGER PRIMARY KEY AUTOINCREMENT,
          alias TEXT DEFAULT '', account TEXT DEFAULT '',
          cookie TEXT DEFAULT '', status TEXT DEFAULT 'offline',
          note TEXT DEFAULT '', created_at TEXT, updated_at TEXT,
          live_status TEXT DEFAULT 'offline', login_type TEXT DEFAULT 'cookie',
          auto_confirm INTEGER DEFAULT 1,       -- 自动点平台「已发货」
          only_send_card INTEGER DEFAULT 0,     -- 只发卡券、不点平台发货
          auto_rate INTEGER DEFAULT 0,          -- 自动评价买家
          rate_content TEXT DEFAULT '不错的买家',
          rate_delay INTEGER DEFAULT 30,        -- 发货后延迟多少秒评价
          thanks_enabled INTEGER DEFAULT 0,     -- 好评后自动发消息
          thanks_content TEXT DEFAULT '',
          reply_delay INTEGER DEFAULT 0,        -- 自动回复延迟（秒）
          notify_off INTEGER DEFAULT 0          -- 关闭该账号的未读通知
        );
        """)
        defaults = {
            "auto_reply": "on", "auto_delivery": "on",
            "default_reply": "您好，稍等一下哦～", "seller_name": "小店",
        }
        for k, v in defaults.items():
            c.execute("INSERT OR IGNORE INTO settings(key,value) VALUES(?,?)", (k, v))
        # 首次运行灌入演示数据
        if c.execute("SELECT COUNT(*) FROM products").fetchone()[0] == 0:
            seed(c)
        migrate_owner(c)


def migrate_owner(c):
    """兼容旧库：补齐 owner_id 列，并把历史数据归属到首个管理员。
    这样升级后老数据不会丢，且默认归管理员可见。"""
    admin = c.execute("SELECT id FROM users WHERE is_admin=1 ORDER BY id LIMIT 1").fetchone()
    admin_id = admin[0] if admin else 1
    # users 补 enabled 列（账号启用/禁用）
    ucols = [r[1] for r in c.execute("PRAGMA table_info(users)")]
    if "enabled" not in ucols:
        c.execute("ALTER TABLE users ADD COLUMN enabled INTEGER DEFAULT 1")
    for table in ("products", "cards", "keywords", "orders", "messages", "logs", "settings", "xianyu_accounts"):
        cols = [r[1] for r in c.execute(f"PRAGMA table_info({table})")]
        if "owner_id" not in cols:
            c.execute(f"ALTER TABLE {table} ADD COLUMN owner_id INTEGER")
            c.execute(f"UPDATE {table} SET owner_id=? WHERE owner_id IS NULL", (admin_id,))
    # 商品：接入闲鱼后新增来源标识字段 + 发货策略字段
    pcols = [r[1] for r in c.execute("PRAGMA table_info(products)")]
    for col, ddl in (("item_id", "TEXT DEFAULT ''"), ("account_id", "INTEGER DEFAULT 0"),
                     ("image", "TEXT DEFAULT ''"), ("source", "TEXT DEFAULT 'manual'"),
                     ("xianyu_status", "TEXT DEFAULT 'onsale'"),
                     ("card_id", "INTEGER DEFAULT 0"), ("auto_ship", "INTEGER DEFAULT 1"),
                     ("auto_confirm", "INTEGER DEFAULT 1"), ("auto_rate", "INTEGER DEFAULT 0"),
                     ("only_card", "INTEGER DEFAULT 0"),
                     ("multi_quantity_delivery", "INTEGER DEFAULT 0"),
                     ("delay_min", "INTEGER DEFAULT 0"), ("delay_max", "INTEGER DEFAULT 0"),
                     ("updated_at", "TEXT DEFAULT ''")):
        if col not in pcols:
            c.execute(f"ALTER TABLE products ADD COLUMN {col} {ddl}")
    # 卡券：从「纯卡密」升级为 code/text/image 三种类型
    ccols = [r[1] for r in c.execute("PRAGMA table_info(cards)")]
    for col, ddl in (("name", "TEXT DEFAULT ''"), ("type", "TEXT DEFAULT 'code'"),
                     ("content", "TEXT DEFAULT ''"), ("item_id", "TEXT DEFAULT ''"),
                     ("delay_seconds", "INTEGER DEFAULT 0"), ("only_card", "INTEGER DEFAULT 0"),
                     ("enabled", "INTEGER DEFAULT 1"), ("images", "TEXT DEFAULT '[]'"),
                     ("text_template", "TEXT DEFAULT ''"),
                     ("use_no_logistics_form", "INTEGER DEFAULT 0")):
        if col not in ccols:
            c.execute(f"ALTER TABLE cards ADD COLUMN {col} {ddl}")
    # 卡密分组：分组级发货话术（文字+卡密），并把历史分组名灌进分组表
    gcols = [r[1] for r in c.execute("PRAGMA table_info(card_groups)")]
    for col, ddl in (("text_template", "TEXT DEFAULT ''"), ("remark", "TEXT DEFAULT ''"),
                     ("owner_id", "INTEGER")):
        if col not in gcols:
            c.execute(f"ALTER TABLE card_groups ADD COLUMN {col} {ddl}")
    for r in c.execute("SELECT DISTINCT group_name, owner_id FROM cards").fetchall():
        gname = (r["group_name"] or "").strip()
        if not gname:
            continue
        c.execute("INSERT OR IGNORE INTO card_groups(name,text_template,remark,created_at,owner_id) "
                  "VALUES(?,?,?,?,?)", (gname, "", "", now(), r["owner_id"]))
    # 老数据：image 类型原本把图片地址写在 content 里（每行一个）→ 搬到 images
    for r in c.execute("SELECT id,content,images FROM cards WHERE type='image'").fetchall():
        cur_imgs = (r["images"] or "").strip()
        if cur_imgs in ("", "[]", "null"):
            urls = [ln.strip() for ln in (r["content"] or "").splitlines() if ln.strip().startswith("http")]
            if urls:
                c.execute("UPDATE cards SET images=?, content='' WHERE id=?",
                          (json.dumps(urls[:2], ensure_ascii=False), r["id"]))
    # 订单：平台订单号 / 评价 / 发货方式
    ocols = [r[1] for r in c.execute("PRAGMA table_info(orders)")]
    for col, ddl in (("item_id", "TEXT DEFAULT ''"), ("account_id", "INTEGER DEFAULT 0"),
                     ("trade_id", "TEXT DEFAULT ''"), ("buyer_id", "TEXT DEFAULT ''"),
                     ("is_rated", "INTEGER DEFAULT 0"), ("ship_mode", "TEXT DEFAULT ''"),
                     ("card_id", "INTEGER DEFAULT 0"), ("delivery_fail", "TEXT DEFAULT ''"),
                     ("delivery_images", "TEXT DEFAULT '[]'"), ("quantity", "INTEGER DEFAULT 1")):
        if col not in ocols:
            c.execute(f"ALTER TABLE orders ADD COLUMN {col} {ddl}")
    # 消息：接入闲鱼后新增发送者字段
    mcols = [r[1] for r in c.execute("PRAGMA table_info(messages)")]
    for col, ddl in (("sender_id", "TEXT DEFAULT ''"), ("nick", "TEXT DEFAULT ''"),
                     ("item_id", "TEXT DEFAULT ''"), ("account_id", "INTEGER DEFAULT 0"),
                     ("is_read", "INTEGER DEFAULT 0"), ("msg_id", "TEXT DEFAULT ''"),
                     ("msg_type", "TEXT DEFAULT 'text'"), ("images", "TEXT DEFAULT '[]'")):
        if col not in mcols:
            c.execute(f"ALTER TABLE messages ADD COLUMN {col} {ddl}")
    c.execute("CREATE INDEX IF NOT EXISTS idx_msg_session ON messages(session_id, id)")
    # 账号：登录方式/在线状态 + 发货与评价策略
    acols = [r[1] for r in c.execute("PRAGMA table_info(xianyu_accounts)")]
    for col, ddl in (("live_status", "TEXT DEFAULT 'offline'"),
                     ("login_type", "TEXT DEFAULT 'cookie'"),
                     ("auto_confirm", "INTEGER DEFAULT 1"), ("only_send_card", "INTEGER DEFAULT 0"),
                     ("auto_rate", "INTEGER DEFAULT 0"),
                     ("rate_content", "TEXT DEFAULT '不错的买家'"),
                     ("rate_delay", "INTEGER DEFAULT 30"),
                     ("thanks_enabled", "INTEGER DEFAULT 0"),
                     ("thanks_content", "TEXT DEFAULT ''"),
                     ("reply_delay", "INTEGER DEFAULT 0"),
                     ("notify_off", "INTEGER DEFAULT 0"),
                     # 登录态 / 续期（学习自 xianyu-auto-reply）
                     ("device_id", "TEXT DEFAULT ''"),
                     ("im_token", "TEXT DEFAULT ''"),              # 缓存的 IM 长连接 token（GH token 缓存）
                     ("token_expire_at", "REAL DEFAULT 0"),        # token 缓存到期时间戳（GH 20h 刷新）
                     ("token_state", "TEXT DEFAULT ''"),
                     ("token_note", "TEXT DEFAULT ''"),
                     ("last_renew_at", "TEXT DEFAULT ''"),
                     ("last_token_at", "TEXT DEFAULT ''"),
                     ("renew_count", "INTEGER DEFAULT 0"),
                     ("auto_renew", "INTEGER DEFAULT 1"),
                     # 手机号密码登录续期（学习自 xianyu-auto-reply 协议登录）
                     ("login_phone", "TEXT DEFAULT ''"),
                     ("login_password", "TEXT DEFAULT ''")):
        if col not in acols:
            c.execute(f"ALTER TABLE xianyu_accounts ADD COLUMN {col} {ddl}")
    # settings 旧表主键仅 key，需重建为 (key, owner_id) 联合主键，否则多用户 key 冲突
    cols = [r[1] for r in c.execute("PRAGMA table_info(settings)")]
    pk = [r[1] for r in c.execute("PRAGMA table_info(settings)") if r[5]]
    if pk == ["key"]:
        old = c.execute("SELECT key,value,owner_id FROM settings").fetchall()
        c.execute("DROP TABLE settings")
        c.execute("CREATE TABLE settings(key TEXT, value TEXT, owner_id INTEGER, PRIMARY KEY(key, owner_id))")
        for k, v, o in old:
            c.execute("INSERT INTO settings(key,value,owner_id) VALUES(?,?,?)", (k, v, o if o else admin_id))
    # 历史演示数据的 owner_id 为 NULL，会让所有「按 owner 精确匹配」的查询落空：
    # 取不到卡密（发货挂起）、商品匹配不到（不自动发货）、导入卡密幂等失效（重复堆积）。
    # 统一回填给管理员；多租户场景下这些无主数据本就属于管理员。
    try:
        # card_groups 有 (owner_id,name) 唯一索引，不能和其他表一样直接批量回填：
        # 若已存在 owner 相同的同名分组，UPDATE 会撞唯一索引。单独在下面逐行处理。
        for tbl in ("products", "cards", "orders", "keywords", "rate_texts"):
            cols = [r[1] for r in c.execute(f"PRAGMA table_info({tbl})")]
            if "owner_id" in cols:
                c.execute(f"UPDATE {tbl} SET owner_id=? WHERE owner_id IS NULL", (admin_id,))
    except Exception as e:
        print(f"[repair owner] {e}")
    # 修复历史脏数据：同名分组重复会让列表出现一堆一模一样的分组。
    # 顺序：先逐行处理「无主」记录（有同归属同名就合并删除，否则回填），
    # 再合并同一归属下的重复，最后才建唯一索引；否则历史库会让应用启动直接崩。
    try:
        for r in c.execute("""SELECT id,name,text_template,remark FROM card_groups
                              WHERE owner_id IS NULL""").fetchall():
            dup = c.execute("""SELECT id,text_template,remark FROM card_groups
                               WHERE name=? AND owner_id=? ORDER BY id LIMIT 1""",
                            (r["name"], admin_id)).fetchone()
            if dup:
                tpl = (dup["text_template"] or "").strip() or (r["text_template"] or "").strip()
                remark = (dup["remark"] or "").strip() or (r["remark"] or "").strip()
                c.execute("UPDATE card_groups SET text_template=?,remark=? WHERE id=?",
                          (tpl, remark, dup["id"]))
                c.execute("DELETE FROM card_groups WHERE id=?", (r["id"],))
            else:
                c.execute("UPDATE card_groups SET owner_id=? WHERE id=?", (admin_id, r["id"]))
        dups = c.execute("""SELECT name, owner_id own, MIN(id) keep, COUNT(*) n
                            FROM card_groups WHERE owner_id IS NOT NULL
                            GROUP BY owner_id, name HAVING n>1""").fetchall()
        for d in dups:
            name, own, keep = d["name"], d["own"], d["keep"]
            keeper = c.execute("SELECT text_template,remark FROM card_groups WHERE id=?", (keep,)).fetchone()
            tpl = (keeper["text_template"] or "").strip()
            remark = (keeper["remark"] or "").strip()
            for o in c.execute("""SELECT text_template,remark FROM card_groups
                                  WHERE name=? AND owner_id=? AND id<>?""",
                               (name, own, keep)).fetchall():
                if not tpl and (o["text_template"] or "").strip():
                    tpl = o["text_template"].strip()
                if not remark and (o["remark"] or "").strip():
                    remark = o["remark"].strip()
            # 只并话术/备注，不改归属：不同用户的同名分组是各自独立的
            c.execute("UPDATE card_groups SET text_template=?,remark=? WHERE id=?",
                      (tpl, remark, keep))
            c.execute("DELETE FROM card_groups WHERE name=? AND owner_id=? AND id<>?",
                      (name, own, keep))
        c.execute("CREATE UNIQUE INDEX IF NOT EXISTS idx_card_group_name ON card_groups(owner_id, name)")
    except Exception as e:
        print(f"[repair card_groups] {e}")


def owner_of(user):
    """返回该用户可见的 owner_id 过滤条件。管理员看全部(None)，普通用户只看自己。"""
    return None if user.get("is_admin") else user["id"]


def visible(c, table, user, where="1=1", args=(), order=""):
    """按归属过滤查询：管理员返回全部，普通用户仅自己的。"""
    owner = owner_of(user)
    sql = f"SELECT * FROM {table} WHERE {where}"
    a = list(args)
    if owner is not None:
        sql += " AND owner_id=?"
        a.append(owner)
    if order:
        sql += " " + order
    return rows(c, sql, tuple(a))


def can_touch(c, table, rid, user):
    """校验当前用户能否修改/删除某条记录。管理员可操作全部，普通用户仅限自己的。"""
    r = c.execute(f"SELECT owner_id FROM {table} WHERE id=?", (rid,)).fetchone()
    if not r:
        return False
    if user.get("is_admin"):
        return True
    return r["owner_id"] == user["id"]


def seed(c):
    c.execute("INSERT INTO products(name,price,spec,delivery_type,card_group,status,created_at) VALUES(?,?,?,?,?,?,?)",
              ("视频会员·月卡", 15.0, "30天", "code", "vip", "on", now()))
    c.execute("INSERT INTO products(name,price,spec,delivery_type,delivery_content,status,created_at) VALUES(?,?,?,?,?,?,?)",
              ("电子书合集", 9.9, "PDF", "fixed", "下载链接：https://pan.example.com/ebook\n提取码：8888", "on", now()))
    for code in ["VIP-2024-0001", "VIP-2024-0002", "VIP-2024-0003", "VIP-2024-0004", "VIP-2024-0005"]:
        c.execute("INSERT INTO cards(group_name,code,status,created_at) VALUES(?,?,?,?)",
                  ("vip", code, "unused", now()))
    for kw, rep in [("在吗", "在的，请问需要什么？"), ("多少钱", "标价就是实价哦，拍下立马发货～"),
                    ("便宜点", "已经是最低价啦，可以送您一个小赠品～")]:
        c.execute("INSERT INTO keywords(keyword,reply,match_type,status,priority,created_at) VALUES(?,?,?,?,?,?)",
                  (kw, rep, "contains", "on", 0, now()))


# ---------------- 认证工具 ----------------
def hash_password(pw: str, salt: str = None) -> str:
    salt = salt or secrets.token_hex(16)
    dk = hashlib.pbkdf2_hmac("sha256", pw.encode(), bytes.fromhex(salt), 100000)
    return f"{salt}${dk.hex()}"


def verify_password(pw: str, stored: str) -> bool:
    try:
        salt, _ = stored.split("$", 1)
        return hmac.compare_digest(hash_password(pw, salt), stored)
    except Exception:
        return False


def make_token() -> str:
    return secrets.token_urlsafe(32)


def user_from_token(token: str):
    if not token:
        return None
    with tx() as c:
        r = c.execute("""SELECT u.id,u.username,u.is_admin,u.enabled,s.expires_at FROM sessions s
                         JOIN users u ON u.id=s.user_id WHERE s.token=?""", (token,)).fetchone()
        if not r:
            return None
        if r["expires_at"] and datetime.now() > datetime.strptime(r["expires_at"], "%Y-%m-%d %H:%M:%S"):
            c.execute("DELETE FROM sessions WHERE token=?", (token,))
            return None
        if r["enabled"] is not None and not r["enabled"]:
            return None
        return dict(r)


def current_user(request: Request):
    """依次尝试多个 token 来源，任一有效即用。
    注意：反代网关会把 Authorization header 替换成它自己的 token，
    所以不能只认 header —— 必须继续尝试 query 和 cookie。"""
    auth = request.headers.get("Authorization", "")
    candidates = []
    if auth.startswith("Bearer "):
        candidates.append(auth[7:].strip())
    q = request.query_params.get("token", "")
    if q:
        candidates.append(q)
    ck = request.cookies.get("wb_token", "")
    if ck:
        candidates.append(ck)
    for token in candidates:
        u = user_from_token(token)
        if u:
            return u
    return None


def require_user(request: Request):
    u = current_user(request)
    if not u:
        raise HTTPException(401, "未登录或登录已过期")
    return u


def log(c, typ, msg, level="info", owner_id=None):
    c.execute("INSERT INTO logs(type,level,message,created_at,owner_id) VALUES(?,?,?,?,?)",
              (typ, level, msg, now(), owner_id))


def rows(c, sql, args=()):
    return [dict(r) for r in c.execute(sql, args).fetchall()]


# ---------------- 请求模型 ----------------
class ProductIn(BaseModel):
    name: str
    price: float = 0
    spec: str = ""
    delivery_type: str = "code"
    delivery_content: str = ""
    card_group: str = ""
    card_id: int = 0
    auto_ship: int = 1
    auto_confirm: int = 1
    auto_rate: int = 0
    only_card: int = 0
    multi_quantity_delivery: int = 0
    delay_min: int = 0
    delay_max: int = 0
    status: str = "on"


class ProductStrategyIn(BaseModel):
    """商品行内策略：只更新传了的字段，未传的保持不变。"""
    auto_ship: Optional[int] = None
    auto_confirm: Optional[int] = None
    auto_rate: Optional[int] = None
    only_card: Optional[int] = None
    multi_quantity_delivery: Optional[int] = None
    delay_min: Optional[int] = None
    delay_max: Optional[int] = None
    delivery_type: Optional[str] = None
    card_group: Optional[str] = None
    card_id: Optional[int] = None
    delivery_content: Optional[str] = None


class CardImport(BaseModel):
    group_name: str
    codes: str            # 每行一个，支持 "卡号,备注" 取第一段为卡密
    idempotent: bool = True
    delay_seconds: int = 0
    only_card: int = 0
    item_id: str = ""
    text_template: str = ""      # 这批卡密的发货话术（留空沿用分组话术）


class CardIn(BaseModel):
    name: str = ""
    group_name: str = ""
    type: str = "code"          # code=卡密(有数量) / text=纯文字 / image=图片 / rich=图文
    code: str = ""
    content: str = ""
    images: List[str] = []
    delay_seconds: int = 0
    only_card: int = 0
    enabled: int = 1
    item_id: str = ""
    text_template: str = ""     # 卡密发货话术（文字+卡密），留空用分组话术
    use_no_logistics_form: int = 0  # 纯文字卡券：填到闲鱼无需邮寄凭证，不再发私聊


class CardGroupIn(BaseModel):
    name: str
    text_template: str = ""
    remark: str = ""


class AccountSettingsIn(BaseModel):
    auto_confirm: int = 1
    only_send_card: int = 0
    auto_rate: int = 0
    rate_content: str = "不错的买家"
    rate_delay: int = 30
    thanks_enabled: int = 0
    thanks_content: str = ""
    reply_delay: int = 0


class KeywordIn(BaseModel):
    keyword: str
    reply: str
    match_type: str = "contains"
    status: str = "on"
    priority: int = 0


class OrderIn(BaseModel):
    order_no: str
    buyer: str = ""
    product_id: int
    source: str = "manual"


class MessageIn(BaseModel):
    buyer: str = "买家"
    content: str
    session_id: str = ""


class SettingsIn(BaseModel):
    settings: dict


class RegisterIn(BaseModel):
    username: str
    password: str


class LoginIn(BaseModel):
    username: str
    password: str


class AccountIn(BaseModel):
    alias: str = ""
    account: str = ""
    cookie: str = ""
    status: str = "offline"
    note: str = ""
    login_phone: str = ""
    login_password: str = ""


# ================= 认证 =================
@app.post("/api/auth/register")
def register(d: RegisterIn, request: Request):
    username = d.username.strip()
    if len(username) < 2 or len(username) > 30:
        raise HTTPException(400, "用户名需 2-30 个字符")
    if len(d.password) < 6:
        raise HTTPException(400, "密码至少 6 位")
    with tx() as c:
        if c.execute("SELECT 1 FROM users WHERE username=?", (username,)).fetchone():
            raise HTTPException(400, "用户名已存在")
        is_admin = 1 if c.execute("SELECT COUNT(*) FROM users").fetchone()[0] == 0 else 0
        c.execute("INSERT INTO users(username,pass_hash,is_admin,created_at) VALUES(?,?,?,?)",
                  (username, hash_password(d.password), is_admin, now()))
        log(c, "auth", f"用户 [{username}] 注册成功" + ("（管理员）" if is_admin else ""))
        uid = c.execute("SELECT id FROM users WHERE username=?", (username,)).fetchone()[0]
    token = make_token()
    exp = (datetime.now() + timedelta(days=30)).strftime("%Y-%m-%d %H:%M:%S")
    with tx() as c:
        c.execute("INSERT INTO sessions(token,user_id,expires_at,created_at) VALUES(?,?,?,?)",
                  (token, uid, exp, now()))
    resp = JSONResponse({"ok": True, "username": username, "token": token})
    resp.set_cookie("wb_token", token, max_age=30 * 86400, httponly=True, samesite="lax", path="/")
    return resp


@app.post("/api/auth/login")
def login(d: LoginIn, request: Request):
    with tx() as c:
        u = c.execute("SELECT * FROM users WHERE username=?", (d.username.strip(),)).fetchone()
        if not u or not verify_password(d.password, u["pass_hash"]):
            raise HTTPException(401, "用户名或密码错误")
        if "enabled" in u.keys() and not u["enabled"]:
            raise HTTPException(403, "账号已被管理员禁用")
        token = make_token()
        exp = (datetime.now() + timedelta(days=30)).strftime("%Y-%m-%d %H:%M:%S")
        c.execute("INSERT INTO sessions(token,user_id,expires_at,created_at) VALUES(?,?,?,?)",
                  (token, u["id"], exp, now()))
        log(c, "auth", f"用户 [{u['username']}] 登录")
    resp = JSONResponse({"ok": True, "username": u["username"], "is_admin": bool(u["is_admin"]), "token": token})
    resp.set_cookie("wb_token", token, max_age=30 * 86400, httponly=True, samesite="lax", path="/")
    return resp


@app.post("/api/auth/logout")
def logout(request: Request):
    # 反代网关会替换 Authorization 且吞掉 Set-Cookie，浏览器可能只有 URL 里的 token。
    # 和 current_user 一样把所有来源都清掉，否则「退出登录」看起来点了却没生效。
    auth = request.headers.get("Authorization", "")
    candidates = [auth[7:].strip() if auth.startswith("Bearer ") else "",
                  request.query_params.get("token", ""),
                  request.cookies.get("wb_token", "")]
    with tx() as c:
        for t in candidates:
            if t:
                c.execute("DELETE FROM sessions WHERE token=?", (t,))
    resp = JSONResponse({"ok": True})
    resp.delete_cookie("wb_token")
    return resp


@app.get("/api/auth/me")
def me(request: Request):
    u = current_user(request)
    if not u:
        raise HTTPException(401, "未登录")
    return {"username": u["username"], "is_admin": bool(u["is_admin"])}


@app.get("/api/auth/users")
def list_users(request: Request):
    u = require_user(request)
    if not u.get("is_admin"):
        raise HTTPException(403, "仅管理员可访问")
    with tx() as c:
        users = rows(c, "SELECT id,username,is_admin,enabled,created_at FROM users ORDER BY id")
        for usr in users:
            uid = usr["id"]
            usr["orders"] = c.execute("SELECT COUNT(*) FROM orders WHERE owner_id=?", (uid,)).fetchone()[0]
            usr["revenue"] = c.execute("SELECT COALESCE(SUM(price),0) FROM orders WHERE owner_id=? AND status='shipped'", (uid,)).fetchone()[0]
            usr["products"] = c.execute("SELECT COUNT(*) FROM products WHERE owner_id=?", (uid,)).fetchone()[0]
            usr["cards"] = c.execute("SELECT COUNT(*) FROM cards WHERE owner_id=?", (uid,)).fetchone()[0]
            usr["accounts"] = c.execute("SELECT COUNT(*) FROM xianyu_accounts WHERE owner_id=?", (uid,)).fetchone()[0]
        return users


# ================= 管理员后台 =================
@app.put("/api/admin/users/{uid}")
def admin_update_user(uid: int, d: dict, request: Request):
    """管理员：设置用户的管理员身份 / 启用禁用。"""
    u = require_user(request)
    if not u.get("is_admin"):
        raise HTTPException(403, "仅管理员可操作")
    with tx() as c:
        target = c.execute("SELECT * FROM users WHERE id=?", (uid,)).fetchone()
        if not target:
            raise HTTPException(404, "用户不存在")
        if uid == u["id"] and d.get("is_admin") is False:
            raise HTTPException(400, "不能取消自己的管理员身份")
        sets, args = [], []
        if "is_admin" in d:
            sets.append("is_admin=?"); args.append(1 if d["is_admin"] else 0)
        if "enabled" in d:
            sets.append("enabled=?"); args.append(1 if d["enabled"] else 0)
        if sets:
            args.append(uid)
            c.execute("UPDATE users SET " + ",".join(sets) + " WHERE id=?", tuple(args))
            log(c, "admin", f"管理员调整用户 [{target['username']}]：{d}", owner_id=u["id"])
        return {"ok": True}


@app.delete("/api/admin/users/{uid}")
def admin_delete_user(uid: int, request: Request):
    """管理员：删除用户及其所有数据。"""
    u = require_user(request)
    if not u.get("is_admin"):
        raise HTTPException(403, "仅管理员可操作")
    if uid == u["id"]:
        raise HTTPException(400, "不能删除自己")
    with tx() as c:
        target = c.execute("SELECT username FROM users WHERE id=?", (uid,)).fetchone()
        if not target:
            raise HTTPException(404, "用户不存在")
        for t in ("products", "cards", "keywords", "orders", "messages", "logs", "settings", "xianyu_accounts", "sessions"):
            col = "user_id" if t == "sessions" else "owner_id"
            try:
                c.execute(f"DELETE FROM {t} WHERE {col}=?", (uid,))
            except Exception:
                pass
        c.execute("DELETE FROM users WHERE id=?", (uid,))
        log(c, "admin", f"管理员删除用户 [{target['username']}] 及其数据", owner_id=u["id"])
        return {"ok": True}


@app.get("/api/admin/overview")
def admin_overview(request: Request):
    """管理员：全站汇总统计。"""
    u = require_user(request)
    if not u.get("is_admin"):
        raise HTTPException(403, "仅管理员可访问")
    with tx() as c:
        return {
            "total_users": c.execute("SELECT COUNT(*) FROM users").fetchone()[0],
            "active_users": c.execute("SELECT COUNT(*) FROM users WHERE enabled=1").fetchone()[0],
            "total_orders": c.execute("SELECT COUNT(*) FROM orders").fetchone()[0],
            "total_revenue": c.execute("SELECT COALESCE(SUM(price),0) FROM orders WHERE status='shipped'").fetchone()[0],
            "total_products": c.execute("SELECT COUNT(*) FROM products").fetchone()[0],
            "total_cards": c.execute("SELECT COUNT(*) FROM cards").fetchone()[0],
            "total_accounts": c.execute("SELECT COUNT(*) FROM xianyu_accounts").fetchone()[0],
            "recent_logs": rows(c, "SELECT * FROM logs ORDER BY id DESC LIMIT 15"),
        }


# ================= 闲鱼账号（控制端） =================
@app.get("/api/accounts")
def get_accounts(request: Request):
    u = require_user(request)
    with tx() as c:
        items = visible(c, "xianyu_accounts", u, order="ORDER BY id DESC")
    # 密码绝不下发：只回传「是否已存密码」供前端判断是否可用密码续期
    for it in items:
        it["has_password"] = bool(it.get("login_password"))
        it.pop("login_password", None)
    return items


@app.post("/api/accounts")
def add_account(a: AccountIn, request: Request):
    u = require_user(request)
    cookie = a.cookie.strip()
    with tx() as c:
        cur = c.execute("INSERT INTO xianyu_accounts(alias,account,cookie,status,note,created_at,updated_at,owner_id,login_phone,login_password) VALUES(?,?,?,?,?,?,?,?,?,?)",
                        (a.alias.strip(), a.account.strip(), cookie,
                         "online" if cookie else a.status, a.note.strip(), now(), now(), u["id"],
                         a.login_phone.strip(), a.login_password))
        aid = cur.lastrowid
        log(c, "account", f"添加闲鱼账号 [{a.alias or a.account}]", owner_id=u["id"])
    if cookie:
        start_client(aid)   # 粘贴的 Cookie 直接尝试连上，不用再点一次启动
    return {"ok": True, "id": aid}


@app.put("/api/accounts/{aid}")
def upd_account(aid: int, a: AccountIn, request: Request):
    u = require_user(request)
    with tx() as c:
        if not can_touch(c, "xianyu_accounts", aid, u):
            raise HTTPException(403, "无权操作此账号")
        old = c.execute("SELECT cookie,login_password FROM xianyu_accounts WHERE id=?", (aid,)).fetchone()
        cookie = a.cookie.strip()
        # 密码留空表示不修改（编辑弹窗不回填明文密码）
        pwd = a.login_password if a.login_password else (old["login_password"] if old else "")
        c.execute("UPDATE xianyu_accounts SET alias=?,account=?,cookie=?,status=?,note=?,login_phone=?,login_password=?,updated_at=? WHERE id=?",
                  (a.alias.strip(), a.account.strip(), cookie,
                   "online" if cookie else a.status, a.note.strip(),
                   a.login_phone.strip(), pwd, now(), aid))
        changed = cookie and (not old or old["cookie"] != cookie)
    if changed:
        stop_client(aid)
        start_client(aid)
    return {"ok": True}


@app.post("/api/accounts/notify")
def accounts_notify(d: dict, request: Request):
    """批量关闭/开启未读通知（关闭后侧边栏红点不再统计该账号）。"""
    u = require_user(request)
    ids = [int(x) for x in ((d or {}).get("ids") or []) if str(x).isdigit()][:200]
    off = 1 if (d or {}).get("off") else 0
    n = 0
    with tx() as c:
        for aid in ids:
            if not can_touch(c, "xianyu_accounts", aid, u):
                continue
            c.execute("UPDATE xianyu_accounts SET notify_off=? WHERE id=?", (off, aid))
            n += 1
        log(c, "account", f"{'关闭' if off else '开启'}账号通知：{n} 个", owner_id=u["id"])
    return {"ok": True, "count": n}


@app.post("/api/accounts/import")
def import_accounts(d: dict, request: Request):
    """批量导入账号（JSON 备份）。按 Cookie / 账号去重，已存在则跳过。"""
    u = require_user(request)
    items = (d or {}).get("items") or []
    if not isinstance(items, list):
        raise HTTPException(400, "格式不正确：items 应为数组")
    added = skipped = 0
    with tx() as c:
        for it in items[:200]:
            if not isinstance(it, dict):
                continue
            alias = str(it.get("alias") or "").strip()[:60]
            account = str(it.get("account") or "").strip()[:80]
            cookie = str(it.get("cookie") or "").strip()
            note = str(it.get("note") or "").strip()[:200]
            if not (cookie or account or alias):
                continue
            dup = None
            if cookie:
                dup = c.execute("SELECT id FROM xianyu_accounts WHERE cookie=? AND owner_id=?",
                                (cookie, u["id"])).fetchone()
            if not dup and account:
                dup = c.execute("SELECT id FROM xianyu_accounts WHERE account=? AND owner_id=?",
                                (account, u["id"])).fetchone()
            if dup:
                skipped += 1
                continue
            c.execute("""INSERT INTO xianyu_accounts(alias,account,cookie,status,note,created_at,
                         updated_at,owner_id) VALUES(?,?,?,'offline',?,?,?,?)""",
                      (alias, account, cookie, note, now(), now(), u["id"]))
            added += 1
        log(c, "account", f"导入闲鱼账号：新增 {added}，跳过 {skipped}", owner_id=u["id"])
    return {"ok": True, "added": added, "skipped": skipped}


@app.post("/api/accounts/clear-cookie")
def clear_accounts_cookie(d: dict, request: Request):
    """批量清除 Cookie（Token 缓存）：清空后需重新扫码，已连接的会断开。"""
    u = require_user(request)
    ids = [int(x) for x in ((d or {}).get("ids") or []) if str(x).isdigit()][:200]
    n = 0
    for aid in ids:
        with tx() as c:
            if not can_touch(c, "xianyu_accounts", aid, u):
                continue
            c.execute("""UPDATE xianyu_accounts SET cookie='', status='offline',
                         live_status='offline', updated_at=? WHERE id=?""", (now(), aid))
            log(c, "account", f"清除账号 #{aid} 的 Cookie", owner_id=u["id"])
            n += 1
        stop_client(aid)
    return {"ok": True, "count": n}


def _renew_one(aid: int, u) -> dict:
    """单账号续期：hasLogin 续长期 Cookie → 取 IM token 验证 → 重连长连接。

    返回结构给前端直接用：{id, ok, kind, msg, detail}
    """
    with tx() as c:
        if not can_touch(c, "xianyu_accounts", aid, u):
            return {"id": aid, "ok": False, "kind": "forbidden", "msg": "无权操作"}
        acc = c.execute("SELECT * FROM xianyu_accounts WHERE id=?", (aid,)).fetchone()
    if not acc:
        return {"id": aid, "ok": False, "kind": "invalid", "msg": "账号不存在"}
    cookie = (acc["cookie"] or "").strip()
    if not cookie:
        return {"id": aid, "ok": False, "kind": "invalid", "msg": "Cookie 为空，请重新登录"}

    dev = (acc["device_id"] or "").strip()
    if not dev:
        import xianyu_api
        dev = xianyu_live.gen_device_id(xianyu_api.parse_cookie(cookie).get("unb", ""))
    res = xianyu_session.probe(cookie, dev, renew_cookie=True)
    kind = res.get("kind") or "fail"
    note = (res.get("msg") or "")[:240]
    state = "ok" if res.get("ok") else kind
    try:
        with tx() as c:
            c.execute("""UPDATE xianyu_accounts SET cookie=?, device_id=?, token_state=?, token_note=?,
                         last_renew_at=?, renew_count=COALESCE(renew_count,0)+1, updated_at=? WHERE id=?""",
                      (res.get("cookie_str") or cookie, dev, state, note, now(), now(), aid))
            c.execute("UPDATE xianyu_accounts SET status=?, live_status=? WHERE id=?",
                      ("expired" if kind in ("session", "invalid") else acc["status"],
                       "expired" if kind in ("session", "invalid") else acc["live_status"], aid))
            log(c, "account",
                f"账号 [{acc['alias'] or acc['account'] or aid}] 续期{'成功' if res.get('ok') else '失败'}：{note}"[:200],
                level="" if res.get("ok") else "warn", owner_id=acc["owner_id"])
    except Exception as e:
        print(f"[renew save error] {e}")

    if res.get("ok"):
        ok, msg = start_client(aid)
        if not ok:
            return {"id": aid, "ok": False, "kind": "invalid", "msg": msg}
        return {"id": aid, "ok": True, "kind": "ok",
                "msg": f"续期成功，连接已重建（{note or 'Cookie 已刷新'}）"}
    return {"id": aid, "ok": False, "kind": kind, "msg": note or "续期失败"}


@app.post("/api/accounts/{aid}/renew")
def renew_account(aid: int, request: Request):
    """单账号续期（UI 每行的「续期」按钮）。"""
    u = require_user(request)
    return _renew_one(aid, u)


@app.post("/api/accounts/{aid}/password_renew")
def password_renew_account(aid: int, request: Request):
    """用账号保存的手机号 + 密码重新登录，拿全新 Cookie 完成续期。

    学习自 GH 项目的「协议登录兜底」：RSA 加密 password2 → login.do。
    触发滑块 / 人脸时如实告知改用扫码，不自动跑打码接口。
    """
    u = require_user(request)
    with tx() as c:
        if not can_touch(c, "xianyu_accounts", aid, u):
            raise HTTPException(403, "无权操作此账号")
        acc = c.execute("SELECT * FROM xianyu_accounts WHERE id=?", (aid,)).fetchone()
    if not acc:
        raise HTTPException(404, "账号不存在")
    phone = (acc["login_phone"] or "").strip()
    pwd = acc["login_password"] or ""
    if not phone or not pwd:
        return {"ok": False, "kind": "no_credential",
                "msg": "请先在「编辑账号」里填写登录手机号和密码，才能用密码续期"}

    lr = xianyu_pwdlogin.password_login(phone, pwd)
    if not lr.get("ok"):
        branch = lr.get("branch", "fail")
        msg = lr.get("msg") or "密码登录失败"
        with tx() as c:
            log(c, "account",
                f"账号 [{acc['alias'] or acc['account'] or aid}] 密码续期失败：{msg}"[:200],
                level="warn", owner_id=acc["owner_id"])
        return {"ok": False, "kind": branch, "msg": msg}

    # 全新 Cookie 走 probe：hasLogin 滚长期 Cookie + 取 IM token 触发 _m_h5_tk 补齐
    new_cookie = lr["cookie_str"]
    dev = (acc["device_id"] or "").strip()
    if not dev:
        dev = xianyu_live.gen_device_id(lr.get("unb", ""))
    pr = xianyu_session.probe(new_cookie, dev, renew_cookie=True)
    final_cookie = pr.get("cookie_str") or new_cookie
    state = "ok" if pr.get("ok") else (pr.get("kind") or "fail")
    note = "密码登录成功" + ("" if pr.get("ok") else f"（令牌：{pr.get('msg') or '待刷新'}）")
    try:
        with tx() as c:
            c.execute("""UPDATE xianyu_accounts SET cookie=?, device_id=?, token_state=?, token_note=?,
                         last_renew_at=?, renew_count=COALESCE(renew_count,0)+1,
                         status='online', live_status='connecting', updated_at=? WHERE id=?""",
                      (final_cookie, dev, state, note[:240], now(), now(), aid))
            log(c, "account",
                f"账号 [{acc['alias'] or acc['account'] or aid}] 密码续期成功：{note}"[:200],
                owner_id=acc["owner_id"])
    except Exception as e:
        print(f"[password renew save error] {e}")

    stop_client(aid)
    ok, smsg = start_client(aid)
    return {"ok": True, "kind": "ok",
            "msg": "密码登录成功，Cookie 已更新" + ("，监听已重连" if ok else f"（重连：{smsg}）")}


@app.post("/api/accounts/{aid}/auto_renew")
def set_auto_renew(aid: int, d: dict, request: Request):
    """开启/关闭该账号的后台自动续期（每 6 小时滚一次长期 Cookie）。"""
    u = require_user(request)
    on = 1 if (d or {}).get("on") else 0
    with tx() as c:
        if not can_touch(c, "xianyu_accounts", aid, u):
            raise HTTPException(403, "无权操作此账号")
        c.execute("UPDATE xianyu_accounts SET auto_renew=? WHERE id=?", (on, aid))
    return {"ok": True, "auto_renew": on}


@app.get("/api/accounts/{aid}/session")
def account_session(aid: int, request: Request):
    """登录态详情：令牌状态、上次续期、Cookie 字段（只给名字和长度）。"""
    u = require_user(request)
    with tx() as c:
        if not can_touch(c, "xianyu_accounts", aid, u):
            raise HTTPException(403, "无权操作此账号")
        acc = c.execute("SELECT * FROM xianyu_accounts WHERE id=?", (aid,)).fetchone()
    if not acc:
        raise HTTPException(404, "账号不存在")
    import xianyu_api
    fields = xianyu_session.cookie_fields(acc["cookie"] or "")
    return {"id": aid, "token_state": acc["token_state"] or "", "token_note": acc["token_note"] or "",
            "last_renew_at": acc["last_renew_at"] or "", "last_token_at": acc["last_token_at"] or "",
            "renew_count": acc["renew_count"] or 0, "auto_renew": int(acc["auto_renew"] or 0),
            "live_status": acc["live_status"] or "offline",
            "fields": fields, "missing": xianyu_session.missing_fields(acc["cookie"] or ""),
            "unb": xianyu_api.parse_cookie(acc["cookie"] or "").get("unb", "")}


@app.post("/api/accounts/renew")
def renew_accounts(d: dict, request: Request):
    """批量续期（不同账号并行，最多 4 个线程）。"""
    u = require_user(request)
    ids = [int(x) for x in ((d or {}).get("ids") or []) if str(x).isdigit()][:50]
    if not ids:
        return {"ok": True, "started": 0, "failed": 0, "items": [], "msg": "没有可续期的账号"}
    import concurrent.futures
    results = []
    with concurrent.futures.ThreadPoolExecutor(max_workers=min(4, len(ids))) as ex:
        for r in ex.map(lambda x: _renew_one(x, u), ids):
            results.append(r)
    ok = sum(1 for r in results if r["ok"])
    fail = len(results) - ok
    detail = {}
    for r in results:
        if not r["ok"]:
            detail[r["kind"]] = detail.get(r["kind"], 0) + 1
    tip = {"risk": "风控冷却", "session": "需重新扫码", "invalid": "Cookie 不完整",
           "network": "网络异常", "token": "令牌刷新失败"}
    extra = "，".join(f"{tip.get(k, k)} {v} 个" for k, v in detail.items())
    return {"ok": True, "started": ok, "failed": fail, "items": results,
            "msg": f"续期成功 {ok} 个" + (f"，失败 {fail} 个（{extra}）" if fail else "")}



@app.delete("/api/accounts/{aid}")
def del_account(aid: int, request: Request):
    u = require_user(request)
    with tx() as c:
        if not can_touch(c, "xianyu_accounts", aid, u):
            raise HTTPException(403, "无权操作此账号")
        c.execute("DELETE FROM xianyu_accounts WHERE id=?", (aid,))
        log(c, "account", f"删除闲鱼账号 #{aid}", owner_id=u["id"])
        return {"ok": True}


@app.post("/api/accounts/{aid}/settings")
def save_account_settings(aid: int, d: AccountSettingsIn, request: Request):
    """账号级发货 / 评价策略。

    auto_confirm     发货后自动在闲鱼点「已发货」
    only_send_card   只发卡券、不点发货（订单保持待发货，由卖家手动点）
    auto_rate        自动评价买家
    """
    u = require_user(request)
    with tx() as c:
        if not can_touch(c, "xianyu_accounts", aid, u):
            raise HTTPException(403, "无权操作此账号")
        acc = c.execute("SELECT * FROM xianyu_accounts WHERE id=?", (aid,)).fetchone()
        if not acc:
            raise HTTPException(404, "账号不存在")
        c.execute("""UPDATE xianyu_accounts SET auto_confirm=?,only_send_card=?,auto_rate=?,
                     rate_content=?,rate_delay=?,thanks_enabled=?,thanks_content=?,reply_delay=?,
                     updated_at=? WHERE id=?""",
                  (1 if d.auto_confirm else 0, 1 if d.only_send_card else 0,
                   1 if d.auto_rate else 0, (d.rate_content or "不错的买家")[:200],
                   max(0, min(d.rate_delay, 86400)), 1 if d.thanks_enabled else 0,
                   (d.thanks_content or "")[:500], max(0, min(d.reply_delay, 3600)),
                   now(), aid))
        log(c, "account",
            f"账号 [{acc['alias'] or acc['account']}] 发货设置更新：自动发货={'开' if d.auto_confirm else '关'}，"
            f"只发卡券={'开' if d.only_send_card else '关'}，自动评价={'开' if d.auto_rate else '关'}",
            owner_id=acc["owner_id"])
    return {"ok": True}


# ================= 闲鱼真实接口（学习自优秀项目）=================
import xianyu_qr
import xianyu_api
import xianyu_live
import xianyu_session
import xianyu_pwdlogin
import xianyu_item

# 服务器闲鱼客户端池：account_id -> XianyuClient
CLIENTS = {}
CLIENTS_LOCK = threading.Lock()


def _save_refreshed_cookie(aid, old_cookie, new_cookie):
    """mtop 调用在令牌过期重签后会下发新的 _m_h5_tk，必须回写库。

    以前只有「商品同步」回写，订单同步 / 待评价列表 / 确认发货 / 评价
    都不回写，导致每次都拿旧令牌去签、反复触发重签重试，看起来像
    「接口没权限」。刷新后的 Cookie 同时同步给正在跑的长连接。
    """
    if not aid or not new_cookie or new_cookie == old_cookie:
        return False
    try:
        with tx() as c:
            c.execute("""UPDATE xianyu_accounts SET cookie=?, last_token_at=?, updated_at=?
                         WHERE id=?""", (new_cookie, now(), now(), aid))
        cl = CLIENTS.get(aid)
        if cl:
            cl.cookie = new_cookie
        return True
    except Exception as e:
        print(f"[save refreshed cookie] {e}")
        return False


def _on_xianyu_message(account_id, msg):
    """收到闲鱼推送 → 落库 + 自动回复。

    - is_self=True 是自己在手机/电脑端发出的，记为 out，让网页端看到完整对话
    - 图片消息存 images JSON，自动回复只处理纯文本
    - 同一 msg_id 只入库一次（服务端会重推）
    """
    try:
        images = json.dumps(msg.get("images") or [], ensure_ascii=False)
        with tx() as c:
            acc = c.execute("SELECT * FROM xianyu_accounts WHERE id=?", (account_id,)).fetchone()
            owner_id = acc["owner_id"] if acc else None
            mid = msg.get("msg_id") or ""
            if mid and c.execute("SELECT 1 FROM messages WHERE msg_id=? AND account_id=?",
                                 (mid, account_id)).fetchone():
                return
            direction = "out" if msg.get("is_self") else "in"
            c.execute("""INSERT INTO messages(session_id,buyer,direction,content,reply_type,
                         created_at,owner_id,sender_id,nick,item_id,account_id,is_read,
                         msg_id,msg_type,images)
                         VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                      (msg["chat_id"], msg.get("nick") or msg.get("sender_id", ""),
                       direction, msg["content"],
                       "sync" if direction == "out" else "xianyu", msg["time"], owner_id,
                       msg.get("sender_id", ""), msg.get("nick", ""),
                       msg.get("item_id", ""), account_id,
                       1 if direction == "out" else 0,
                       mid, msg.get("msg_type", "text"), images))
            if direction == "in":
                log(c, "message", f"[闲鱼实时] {msg.get('nick','买家')}: {msg['content'][:40]}",
                    owner_id=owner_id)
        if msg.get("is_self"):
            return
        if msg.get("msg_type") == "image":
            return
        if _maybe_auto_ship(account_id, msg):
            return
        _schedule_reply(account_id, msg)
    except Exception as e:
        print(f"[on_message error] {e}")


# ---- 自动回复防抖 + 去重：买家连发几条只回最后一条，同一句话 1 小时内不重复回 ----
_DEBOUNCE = {}
_DEBOUNCE_LOCK = threading.Lock()
_REPLY_SEEN = {}
_REPLY_SEEN_LOCK = threading.Lock()


def _schedule_reply(account_id, msg):
    chat_id = msg["chat_id"]
    with _DEBOUNCE_LOCK:
        old = _DEBOUNCE.get(chat_id)
        if old:
            old.cancel()
        timer = threading.Timer(3.0, _debounced_reply, args=(account_id, msg))
        timer.daemon = True
        _DEBOUNCE[chat_id] = timer
        timer.start()


def _debounced_reply(account_id, msg):
    with _DEBOUNCE_LOCK:
        _DEBOUNCE.pop(msg["chat_id"], None)
    key = f'{msg["chat_id"]}:{msg.get("content","")}'
    now_ts = time.time()
    with _REPLY_SEEN_LOCK:
        for k, t in list(_REPLY_SEEN.items()):
            if now_ts - t > 3600:
                _REPLY_SEEN.pop(k, None)
        if key in _REPLY_SEEN:
            return
        _REPLY_SEEN[key] = now_ts
    _auto_reply_live(account_id, msg)


# 系统通知消息不触发自动回复（参照 zhinianboke/xianyu-auto-reply 的 SYSTEM_MESSAGES_TO_SKIP）。
# 这些不是买家真实提问，机器人回话会很奇怪；付款/发货类由 _maybe_auto_ship 单独处理。
_SYSTEM_REPLY_SKIP = (
    "我已拍下，待付款", "你关闭了订单", "钱款已原路退返", "发来一条消息", "发来一条新消息",
    "你已确认收货，交易成功", "买家确认收货，交易成功", "买家已确认收货", "你已发货",
    "订单已签收", "我已付款", "等待你发货", "等待您发货", "付款完成", "已付款，待发货",
    "快给ta一个评价吧~", "快给ta一个评价吧～", "我完成了评价", "退款成功", "买家申请退款", "卖家同意退款",
    "小心假客服骗钱", "小红花", "蚂蚁森林能量", "闲鱼小红花", "商品信息近期有过变更",
)


def _is_system_notify(text: str) -> bool:
    """是否闲鱼系统通知（非买家真实提问）。

    用精确相等（去掉方括号后），不用子串：避免把买家真实提问
    （如「你已发货了吗」）误当成系统通知而不回复。
    """
    t = str(text or "").strip().strip("[]【】").strip()
    if not t:
        return True
    return t in _SYSTEM_REPLY_SKIP


def _auto_reply_live(account_id, msg):
    """对闲鱼实时消息做关键词自动回复，并通过 WebSocket 发回"""
    client = CLIENTS.get(account_id)
    if not client or client.status != "online":
        return
    text = msg.get("content", "")
    if _is_system_notify(text):
        return
    reply = ""
    reply_kind = "auto"
    reply_delay = 0
    try:
        with tx() as c:
            acc = c.execute("SELECT * FROM xianyu_accounts WHERE id=?", (account_id,)).fetchone()
            owner_id = acc["owner_id"] if acc else None
            reply_delay = int(acc["reply_delay"] or 0) if acc else 0
            setting = c.execute("SELECT value FROM settings WHERE key='auto_reply' AND owner_id=?", (owner_id,)).fetchone()
            if setting and setting["value"] == "off":
                return
            # 关键词匹配（按账号关联的关键词，或全局）
            kws = c.execute("SELECT * FROM keywords WHERE status='on' AND (owner_id=? OR owner_id IS NULL) ORDER BY priority DESC,id ASC",
                            (owner_id,)).fetchall()
            for kw in kws:
                k = kw["keyword"]
                matched = (text.strip() == k) if kw["match_type"] == "exact" else (k in text)
                if matched:
                    reply = kw["reply"]
                    reply_kind = "keyword"
                    break
            if not reply:
                dr = c.execute("SELECT value FROM settings WHERE key='default_reply' AND owner_id=?", (owner_id,)).fetchone()
                if dr and dr["value"]:
                    reply = dr["value"]
                    reply_kind = "default"
    except Exception:
        return
    if reply:
        if reply_delay > 0:
            time.sleep(min(reply_delay, 120))
        ok, err = client.send_text(msg["chat_id"], msg.get("sender_id", ""), reply)
        if ok:
            with tx() as c:
                acc = c.execute("SELECT * FROM xianyu_accounts WHERE id=?", (account_id,)).fetchone()
                c.execute("""INSERT INTO messages(session_id,buyer,direction,content,reply_type,
                             created_at,owner_id,sender_id,nick,item_id,account_id,is_read,
                             msg_type,images)
                             VALUES(?,?,'out',?,?,?,?,?,?,?,?,1,'text','[]')""",
                          (msg["chat_id"], msg.get("nick", ""), reply, reply_kind,
                           now(), acc["owner_id"] if acc else None, "",
                           msg.get("nick", ""), msg.get("item_id", ""), account_id))


# 自动发货触发文案：闲鱼「已付款待发货」系统提醒卡片（参照 zhinianboke/xianyu-auto-reply）。
# 关键：只认系统卡片更新消息，普通聊天文本不算，避免买家手打骗发货。
# 注意「我已拍下，待付款」是待付款状态，绝不能在这里——买家没付钱就发货。
_SHIP_TRIGGER_WORDS = (
    "我已付款，等待你发货", "我已付款，等待您发货", "已付款，待发货",
    "我已付款，请添加自提信息", "记得及时发货", "付款完成", "买家已付款",
)


def _maybe_auto_ship(account_id, msg):
    """买家付款卡片消息 → 延迟 → 取卡券 → （可选）平台确认发货 → 发给买家。

    延迟发货是刻意设计：秒回秒发是最明显的机器人特征。
    订单号用平台真实订单号（付款卡片 orderId），与同步订单一致，同一笔交易
    重复推送不会重复发货。取不到真实订单号则挂起，不生成假号。
    返回 True 表示命中付款流程，不再走关键词自动回复。
    """
    text = str(msg.get("content") or "").strip()
    if not any(w in text for w in _SHIP_TRIGGER_WORDS):
        return False
    # 「我已拍下，待付款」只是拍下未付款，绝不发货
    if "待付款" in text or "我已拍下" in text:
        return False
    # 安全：只有系统卡片更新消息（付款/待发货提醒）才触发发货；
    # 买家手打「我已付款」这类普通聊天文本不能触发。
    # 兼容历史消息：老消息没带 is_card_update 字段时，仍按 raw 结构兜底判断。
    if "is_card_update" in msg:
        if not msg.get("is_card_update"):
            return False
    else:
        raw = msg.get("raw") or {}
        if not (isinstance(raw.get("1"), str) and isinstance(raw.get("4"), dict)
                and "reminderContent" in raw["4"]):
            return False
    # 对齐 GH xianyu_async.py:955-960：普通聊天文本一律不触发自动发货。
    # 双层护栏：即便上面的卡片结构判定有遗漏，纯文本内容也绝不发货。
    if msg.get("is_plain_text"):
        return False
    item_id = str(msg.get("item_id") or "")
    chat_id = str(msg.get("chat_id") or "")
    if not item_id or not chat_id:
        return False
    try:
        with tx() as c:
            acc = c.execute("SELECT * FROM xianyu_accounts WHERE id=?", (account_id,)).fetchone()
            owner_id = acc["owner_id"] if acc else None
            product = c.execute(
                "SELECT * FROM products WHERE item_id=? AND status='on' AND (owner_id=? OR ? IS NULL) ORDER BY id LIMIT 1",
                (item_id, owner_id, owner_id)).fetchone()
        if not product:
            return False
        product = dict(product)
        # 订单号必须是闲鱼平台真实订单号（付款卡片 orderId/tradeId）。
        # 绝不生成 XY 等本地拼号：本地拼号与「同步订单」的真实号不一致，
        # 会导致同一笔交易存两条、同步那条永远 pending（看起来像发货失败）。
        # 付款卡片没带订单号时，回查平台「待发货订单」拿真实号；仍拿不到则挂起，
        # 交给订单页「同步闲鱼订单」或手动处理，不落一条假号订单。
        oid = str(msg.get("order_id") or "").strip()
        if not oid:
            buyer_id = str(msg.get("sender_id") or "")
            with tx() as c:
                acc = c.execute("SELECT * FROM xianyu_accounts WHERE id=?", (account_id,)).fetchone()
            if acc:
                oid = _resolve_trade_id(acc, buyer_id, item_id)
        if not oid:
            with tx() as c:
                log(c, "delivery", f"付款消息未携带真实订单号，平台也未匹配到待发货订单，已挂起待处理（{product['name']} / {msg.get('nick') or '买家'}）。请到订单管理点「同步闲鱼订单」或手动发货。",
                    level="warn", owner_id=owner_id)
            return True   # 命中付款流程、不进关键词回复；但不落假号订单
        order_no = oid
        msg = dict(msg)
        msg["order_id"] = oid    # 让 _do_auto_ship / trade_id 用同一个真实号
        delay = _ship_delay(product, None, account_id)
        if delay > 0:
            with tx() as c:
                log(c, "delivery", f"付款消息命中，{delay} 秒后发货（拟人延迟）", owner_id=owner_id)
        timer = threading.Timer(delay, _do_auto_ship,
                                args=(account_id, msg, product, order_no))
        timer.daemon = True
        timer.start()
        return True
    except Exception as e:
        print(f"[auto ship error] {e}")
        return False


def _resolve_trade_id(acc, buyer_id, item_id):
    """在「待发货」订单里找这笔交易的平台订单号（确认发货/评价都要用）。

    传整个账号行而不是 cookie 字符串，才能把接口重签后下发的新 Cookie 回写库。
    最多翻 3 页，避免待发货订单多于 20 条时匹配不到。
    """
    if not acc:
        return ""
    cookie = acc["cookie"] or ""
    cur = cookie
    try:
        for page in (1, 2, 3):
            r = xianyu_api.fetch_sold_orders(cur, page=page, page_size=20,
                                             query_code="NOT_SHIP")
            if r.get("cookie_str"):
                cur = r["cookie_str"]
            if not r.get("ok"):
                break
            items = r.get("items") or []
            for it in items:
                if it.get("item_id") and it["item_id"] != item_id:
                    continue
                if buyer_id and it.get("buyer_id") and it["buyer_id"] != buyer_id:
                    continue
                _save_refreshed_cookie(acc["id"], cookie, cur)
                return it.get("trade_id") or ""
            if not r.get("has_more") or len(items) < 20:
                break
    except Exception:
        pass
    _save_refreshed_cookie(acc["id"], cookie, cur)
    return ""


# 多数量发货时多条卡密之间的分隔标记：落库时用它拼接，补发/手动发货时按它拆回多条逐条发送。
DELIVERY_SEP = "\n\n——————\n\n"


def _deliver_to_buyer(account_id, chat_id, buyer_id, nick, item_id, content, images,
                      owner_id, prefix="已自动发货，请查收：", reply_type="delivery",
                      deliveries=None):
    """把发货内容逐条发给买家：每条文字先发，图片转存闲鱼 CDN 后逐张发。

    deliveries: 多数量发货时的 [(content, images), ...]，优先使用；
    未传时从 content 里按 DELIVERY_SEP 拆回多条（补发/手动发货场景），
    保证「拍 N 件发 N 张卡密」在自动发货和补发时行为一致。
    返回 (ok, err)。每发出一条都会落库，网页消息中心能看到同一份记录。
    """
    content = (content or "").strip()
    images = [u for u in (images or []) if u][:MAX_CARD_IMAGES]
    if not content and not images and not deliveries:
        return False, "没有可发送的内容"

    client = CLIENTS.get(account_id)
    if not client or client.status != "online":
        return False, "账号离线"

    # 关键（对照 GH）：主动发货前先向平台创建/获取真实单聊会话 cid。
    # 之前直接用 buyer_id 当会话 ID，若买家真实 cid != buyer_id，消息会进一个
    # "空会话"——WebSocket 回执照样成功，但买家在自己会话里看不到（发不出货根因）。
    # 多数量发货的 N 条消息复用同一个真实 cid，只创建一次会话。
    real_cid, cerr = "", ""
    try:
        real_cid = client.ensure_real_chat_id(buyer_id, item_id)
        if not real_cid:
            cerr = "创建会话未返回 cid"
    except Exception as e:
        cerr = str(e)
    if real_cid:
        if real_cid != chat_id:
            with tx() as c:
                log(c, "delivery", f"买家 {buyer_id} 会话 ID 由 {chat_id} 校正为平台真实 cid {real_cid}",
                    level="info", owner_id=owner_id)
        chat_id = real_cid
    else:
        # 拿不到真实 cid 时回退原值，但明确记一条告警，便于定位"货发到哪去了"
        with tx() as c:
            log(c, "delivery", f"创建会话失败，发货回退到 {chat_id}（买家可能看不到）：{cerr}",
                level="warn", owner_id=owner_id)

    # 归一化待发送列表：[(文字, 图片列表), ...]
    if deliveries:
        items = [((c_part or "").strip(),
                  [u for u in (imgs_part or []) if u][:MAX_CARD_IMAGES])
                 for c_part, imgs_part in deliveries]
    else:
        parts = [p.strip() for p in content.split(DELIVERY_SEP) if p.strip()] if content else []
        if parts:
            items = [(p, []) for p in parts]
            if images:
                items.append(("", images))
        else:
            items = [("", images)] if images else []

    # 对齐 GH any_send_failed：返回「是否全部成功」。任一卡券发送失败即 all_ok=False，
    # 这样 _do_auto_ship 不会在买家只收到部分卡券时误点平台发货（否则交易完成、货却没发全）。
    all_ok, errs = True, []
    first_text = True
    for part_content, part_images in items:
        if part_content:
            # 抬头只加在第一条，避免多数量时每条都重复「已自动发货请查收」
            tip = f"{prefix}\n{part_content}" if (prefix and first_text) else part_content
            first_text = False
            ok, err = client.send_text(chat_id, buyer_id, tip)
            if ok:
                with tx() as c:
                    c.execute("""INSERT INTO messages(session_id,buyer,direction,content,reply_type,
                                 created_at,owner_id,sender_id,nick,item_id,account_id,is_read,
                                 msg_type,images)
                                 VALUES(?,?,'out',?,?,?,?,?,?,?,?,1,'text','[]')""",
                              (chat_id, nick or "", tip, reply_type, now(), owner_id, "",
                               nick or "", item_id, account_id))
            else:
                all_ok = False
                errs.append(f"文字：{err}")

        if part_images:
            with tx() as c:
                acc = c.execute("SELECT cookie FROM xianyu_accounts WHERE id=?", (account_id,)).fetchone()
            cookie = acc["cookie"] if acc else ""
            cdn_urls = []
            for src in part_images:
                r = xianyu_api.ensure_cdn_image(account_id, cookie, src)
                if r.get("ok"):
                    cdn_urls.append(r["url"])
                else:
                    all_ok = False
                    errs.append(f"图片上传：{r.get('error','')}")
            if cdn_urls:
                ok, err = client.send_images(chat_id, buyer_id, cdn_urls)
                if ok:
                    with tx() as c:
                        c.execute("""INSERT INTO messages(session_id,buyer,direction,content,reply_type,
                                     created_at,owner_id,sender_id,nick,item_id,account_id,is_read,
                                     msg_type,images)
                                     VALUES(?,?,'out',?,?,?,?,?,?,?,?,1,'image',?)""",
                                  (chat_id, nick or "", f"[图片 {len(cdn_urls)} 张]", reply_type,
                                   now(), owner_id, "", nick or "", item_id, account_id,
                                   json.dumps(cdn_urls, ensure_ascii=False)))
                else:
                    all_ok = False
                    errs.append(f"图片发送：{err}")

    return all_ok, "；".join(errs)[:200]


def _do_auto_ship(account_id, msg, product, order_no):
    """发货入口：先拿 Redis 跨进程锁，再走实际发货。

    对齐 GH auto_delivery_handler.try_acquire_delivery_lock：
    - 多进程/多实例同时收到同一笔订单时，只有一个能拿到锁发货；
    - 锁被别的进程持有 → 跳过（对方正在发，避免重复扣卡/重复发卡）；
    - Redis 不可用 → 降级，仅靠进程内 LOCK + 订单状态幂等（GH 同款降级）。
    """
    rlock = None
    if redis_lock:
        rlock = redis_lock.acquire(order_no, holder=f"acc{account_id}", wait=3)
        if not rlock.acquired and not rlock.degraded:
            with tx() as c:
                log(c, "delivery", f"订单 {order_no} 已有其他进程正在发货，本进程跳过（Redis 分布式锁）",
                    level="info", owner_id=None)
            return
    try:
        _do_auto_ship_locked(account_id, msg, product, order_no)
    finally:
        if rlock:
            rlock.release()


def _do_auto_ship_locked(account_id, msg, product, order_no):
    """延迟到点后真正执行发货（独立线程，异常不外抛）"""
    item_id = str(msg.get("item_id") or "")
    buyer = msg.get("nick") or "闲鱼买家"
    buyer_id = str(msg.get("sender_id") or "")
    owner_id = None
    try:
        with tx() as c:
            acc = c.execute("SELECT * FROM xianyu_accounts WHERE id=?", (account_id,)).fetchone()
            owner_id = acc["owner_id"] if acc else None
        trade_id = str(msg.get("order_id") or "")
        if not trade_id and acc:
            trade_id = _resolve_trade_id(acc, buyer_id, item_id)
        try:
            qty = max(1, int(msg.get("quantity") or 1))
        except Exception:
            qty = 1
        with LOCK, tx() as c:
            ok, content, note, meta = _ship(
                c, order_no, buyer, product, "xianyu", owner_id,
                account_id=account_id, item_id=item_id, buyer_id=buyer_id, trade_id=trade_id,
                quantity=qty)
        if not ok:
            with tx() as c:
                log(c, "delivery", f"闲鱼自动发货未完成：{note}", level="warn", owner_id=owner_id)
            return

        _mark_ship_time(account_id)

        # 【关键顺序】先把卡券内容发给买家，确认 IM 发送成功后再点平台「已发货」。
        # 参照 GH：内容没送达却先点发货，会导致买家没收到东西、交易却已完成（客诉/资损）。
        # 发送失败时订单保持 card_sent，可在订单页「补发」，绝不误点平台发货。
        # 例外：GH「无需邮寄凭证」模式下，卡券文字随点平台发货提交到闲鱼订单凭证，
        # 买家在订单里看到，**不再发私聊**（对齐 GH「开启后不再向买家发送卡券聊天消息」）。
        use_form = bool(meta.get("use_form"))
        if use_form:
            sent_ok, err = True, ""     # 凭证模式：不发 IM，内容走 tradeText
        else:
            sent_ok, err = _deliver_to_buyer(
                account_id, msg["chat_id"], buyer_id, msg.get("nick", ""), item_id,
                content, meta.get("images") or [], owner_id,
                deliveries=meta.get("deliveries"))
        if not sent_ok:
            with tx() as c:
                c.execute("UPDATE orders SET delivery_fail=? WHERE order_no=?",
                          (f"卡券消息发送失败：{err}"[:200], order_no))
                log(c, "delivery", f"订单 {order_no} 卡券消息发送失败：{err}（内容已保存，请在订单管理点「补发」；未点平台发货）",
                    level="warn", owner_id=owner_id)
            return   # 内容没送达，不点平台发货、不评价

        # 平台侧确认发货（只发卡券模式 / 关闭自动确认时跳过）——内容已送达才走到这里
        if meta.get("need_confirm"):
            tid = trade_id or _resolve_trade_id(acc, buyer_id, item_id)
            if tid:
                r = xianyu_api.confirm_ship(acc["cookie"], tid,
                                            trade_text=meta.get("form_trade_text") or "")
                _save_refreshed_cookie(account_id, acc["cookie"], r.get("cookie_str"))
                if r.get("ok"):
                    with tx() as c:
                        c.execute("UPDATE orders SET status='shipped', shipped_at=?, trade_id=?, delivery_fail='' WHERE order_no=?",
                                  (now(), tid, order_no))
                        # 对齐 GH ORDER_ALREADY_DELIVERY：平台此前已发货，不再重复评价，
                        # 记一条告警便于发现「本地重复取卡」的配置问题。
                        if r.get("already"):
                            log(c, "delivery", f"订单 {order_no} 平台显示此前已发货（ORDER_ALREADY_DELIVERY），本地按已发货处理、不重复评价",
                                level="warn", owner_id=owner_id)
                        else:
                            log(c, "delivery", f"订单 {order_no} 卡券已送达，平台已确认发货", owner_id=owner_id)
                    trade_id = tid
                    if r.get("already"):
                        return   # 平台已发货过，跳过随后的自动评价
                else:
                    with tx() as c:
                        c.execute("UPDATE orders SET delivery_fail=? WHERE order_no=?",
                                  (f"平台确认发货失败：{r.get('error','')}"[:200], order_no))
                        log(c, "delivery", f"订单 {order_no} 平台确认发货失败，卡券已发，请手动发货：{r.get('error','')}",
                            level="warn", owner_id=owner_id)
            else:
                with tx() as c:
                    c.execute("UPDATE orders SET delivery_fail=? WHERE order_no=?",
                              ("卡券已发，未匹配到平台订单，请手动点发货", order_no))
                    log(c, "delivery", f"订单 {order_no} 卡券已发，未匹配到平台订单，请手动点发货",
                        level="warn", owner_id=owner_id)
        else:
            # 仅发卡券（不点平台）：卡券已确实送达买家，本地直接标记已发货——
            # 按用户要求不用去闲鱼点发货，也不需要再点「确认发货」。
            with tx() as c:
                c.execute("UPDATE orders SET status='shipped', shipped_at=?, delivery_fail='', ship_mode='card_only' WHERE order_no=?",
                          (now(), order_no))
                log(c, "delivery", f"订单 {order_no} 卡券已送达，本地标记已发货（仅发卡券，未点平台发货）",
                    owner_id=owner_id)

        # 自动评价：只有「点平台发货」这一种方式才会走到这里（need_confirm），
        # 只发内容不点发货的订单仍是待发货、交易未完成，不评价买家。
        if trade_id and meta.get("want_confirm"):
            _schedule_rate(account_id, trade_id, order_no, owner_id,
                           force_rate=bool(int(product.get("auto_rate") or 0)))
    except Exception as e:
        print(f"[do auto ship error] {e}")


RATE_MAX_LEN = 200               # 闲鱼评价上限约 200 字，超出会被截断
RATE_MAX_IMPORT = 1000           # 单次导入最多条数，防止误传超大文件
_RATE_SENT_RE = re.compile(r"(?<=[。！？!?；;])")
_RATE_LEAD_RE = re.compile(r"^(?:\d{1,3}[\.、\)）]\s*|[-*•·]\s+)")


def _split_rate_lines(raw):
    """把粘贴/上传的文本拆成一条条评价（一行一条）。

    - 正常情况：按换行拆；
    - 一大段话没有换行：按句号/问号/感叹号/分号拆成多条；
    - 单句仍超过 200 字：硬切，保证每条都能被闲鱼接受；
    - 自动去掉行首序号（1. / 2、/ - ），并去重。
    """
    text = (raw or "").replace("\r\n", "\n").replace("\r", "\n").replace("\u3000", " ")
    out, seen = [], set()
    for line in text.split("\n"):
        line = line.strip()
        if not line:
            continue
        sent_n = len(_RATE_SENT_RE.findall(line))
        # 超过 200 字，或明显是一整段话（>80 字且至少两句），按句子拆开
        long_para = len(line) > 40 and sent_n >= 2
        if len(line) <= RATE_MAX_LEN and not long_para:
            chunks = [line]
        elif long_para and len(line) <= RATE_MAX_LEN:
            chunks = [s.strip() for s in _RATE_SENT_RE.split(line) if s.strip()]
        else:
            chunks, buf = [], ""
            for seg in _RATE_SENT_RE.split(line):
                if not seg:
                    continue
                if len(buf) + len(seg) <= RATE_MAX_LEN:
                    buf += seg
                    continue
                if buf:
                    chunks.append(buf)
                while len(seg) > RATE_MAX_LEN:
                    chunks.append(seg[:RATE_MAX_LEN])
                    seg = seg[RATE_MAX_LEN:]
                buf = seg
            if buf:
                chunks.append(buf)
        for ch in chunks:
            s = _RATE_LEAD_RE.sub("", ch.strip()).strip()
            if not s or s in seen:
                continue
            seen.add(s)
            out.append(s)
            if len(out) >= RATE_MAX_IMPORT:
                return out
    return out


def _pick_rate_text(owner_id, fallback=""):
    """随机抽一条启用的评价文案；文案库为空时回落到账号里填的默认评价。"""
    if owner_id is not None:
        try:
            with tx() as c:
                row = c.execute(
                    "SELECT * FROM rate_texts WHERE owner_id=? AND enabled=1 "
                    "ORDER BY RANDOM() LIMIT 1", (owner_id,)).fetchone()
                if row:
                    c.execute("UPDATE rate_texts SET used_count=used_count+1 WHERE id=?",
                              (row["id"],))
                    return (row["content"] or "").strip()
        except Exception:
            pass
    return (fallback or "").strip() or "不错的买家"


def _schedule_rate(account_id, trade_id, order_no, owner_id=None, force_rate=False):
    """按账号/商品配置延迟评价买家"""
    try:
        with tx() as c:
            acc = c.execute("SELECT * FROM xianyu_accounts WHERE id=?", (account_id,)).fetchone()
        if not acc:
            return
        if not (int(acc["auto_rate"] or 0) or force_rate):
            return
        delay = max(0, min(int(acc["rate_delay"] or 0), 86400))
        t = threading.Timer(delay, _do_rate, args=(account_id, trade_id, order_no, owner_id))
        t.daemon = True
        t.start()
    except Exception:
        pass


def _do_rate(account_id, trade_id, order_no="", owner_id=None):
    """执行评价；成功后可选发送感谢语"""
    try:
        with tx() as c:
            acc = c.execute("SELECT * FROM xianyu_accounts WHERE id=?", (account_id,)).fetchone()
            if not acc:
                return
            # trade_id 为空时不能用 `trade_id='' OR ...`，否则会把所有
            # 未同步过平台订单号的本地订单一起误标成「已评价」
            if trade_id:
                row = c.execute("SELECT * FROM orders WHERE trade_id=? OR order_no=? LIMIT 1",
                                (trade_id, order_no)).fetchone()
            else:
                row = c.execute("SELECT * FROM orders WHERE order_no=? LIMIT 1", (order_no,)).fetchone()
            if row and int(row["is_rated"] or 0):
                return
        feedback = _pick_rate_text(acc["owner_id"] if "owner_id" in acc.keys() else None,
                                   acc["rate_content"])
        r = xianyu_api.rate_buyer(acc["cookie"], trade_id, feedback)
        _save_refreshed_cookie(account_id, acc["cookie"], r.get("cookie_str"))
        with tx() as c:
            if r.get("ok"):
                if trade_id:
                    c.execute("UPDATE orders SET is_rated=1 WHERE trade_id=? OR order_no=?",
                              (trade_id, order_no))
                elif order_no:
                    c.execute("UPDATE orders SET is_rated=1 WHERE order_no=?", (order_no,))
                log(c, "rate", f"已评价买家（订单 {trade_id}）：{feedback[:20]}",
                    owner_id=row["owner_id"] if row else owner_id)
            else:
                log(c, "rate", f"评价失败（订单 {trade_id}）：{r.get('error','')}"[:160],
                    level="warn", owner_id=row["owner_id"] if row else owner_id)
        # 好评后致谢
        if r.get("ok") and int(acc["thanks_enabled"] or 0) and (acc["thanks_content"] or "").strip():
            client = CLIENTS.get(account_id)
            if client and client.status == "online" and row and row["buyer_id"]:
                # 用平台真实会话 cid（不能拿 buyer_id 当会话，否则买家看不到致谢）
                real_cid = client.ensure_real_chat_id(row["buyer_id"], "")
                if not real_cid:
                    with tx() as c:
                        m = c.execute(
                            "SELECT session_id FROM messages WHERE sender_id=? ORDER BY id DESC LIMIT 1",
                            (row["buyer_id"],)).fetchone()
                        real_cid = m["session_id"] if m else ""
                if real_cid:
                    client.send_text(real_cid, row["buyer_id"], acc["thanks_content"].strip())
    except Exception as e:
        print(f"[rate error] {e}")


def _on_xianyu_status(account_id, status, detail):
    """长连接状态回调：同时维护登录态字段，UI 才能区分
    「离线」「令牌过期可续期」「Cookie 失效需扫码」「风控冷却」。"""
    with tx() as c:
        c.execute("UPDATE xianyu_accounts SET live_status=? WHERE id=?", (status, account_id))
        if status == "online":
            c.execute("""UPDATE xianyu_accounts SET status='online', token_state='ok',
                         token_note='', updated_at=? WHERE id=?""", (now(), account_id))
        elif status == "expired":
            c.execute("""UPDATE xianyu_accounts SET status='expired', token_state='session',
                         token_note=?, updated_at=? WHERE id=?""", (detail[:200], now(), account_id))
        elif status == "risk":
            c.execute("""UPDATE xianyu_accounts SET token_state='risk', token_note=?,
                         updated_at=? WHERE id=?""", (detail[:200], now(), account_id))
        if detail:
            log(c, "account", f"闲鱼账号 #{account_id} 状态：{status} {detail[:60]}")
            if status in ("expired", "risk"):
                log(c, "account", f"账号 #{account_id} {detail[:120]}", level="warn")
                # 登录态失效/风控：作废 token 缓存，下次连接强制重新取（GH 同款）
                c.execute("UPDATE xianyu_accounts SET im_token='', token_expire_at=0 WHERE id=?",
                          (account_id,))


def _on_xianyu_cookie(account_id, cookie, kind=""):
    """长连接自动刷新 Cookie 后写库（令牌滚动续期）。"""
    try:
        with tx() as c:
            c.execute("""UPDATE xianyu_accounts SET cookie=?, last_token_at=?,
                         token_state=?, updated_at=? WHERE id=?""",
                      (cookie, now(), "ok" if kind in ("", "ok") else kind, now(), account_id))
    except Exception as e:
        print(f"[on_cookie error] {e}")



def _get_token_cache(account_id: int, myid: str, device_id: str):
    """读取账号的 token 缓存（GH token 缓存）：device_id 必须匹配才算命中。

    返回可用 token 字符串，或 ""（未命中/已过期/device 不匹配）。
    """
    try:
        with tx() as c:
            r = c.execute("SELECT im_token, device_id, token_expire_at FROM xianyu_accounts WHERE id=?",
                          (account_id,)).fetchone()
        if not r:
            return ""
        # device_id 变了（重新扫码/换设备）→ 旧 token 绑定旧 device，必须作废
        if r["device_id"] and device_id and r["device_id"] != device_id:
            return ""
        if (r["im_token"] or "") and (r["token_expire_at"] or 0) > time.time():
            return r["im_token"]
    except Exception:
        pass
    return ""


def _save_token_cache(account_id: int, token: str, ttl: int = 20 * 3600):
    """写入 token 缓存，默认 20 小时有效（GH TOKEN_REFRESH_INTERVAL=72000s）。"""
    try:
        with tx() as c:
            c.execute("UPDATE xianyu_accounts SET im_token=?, token_expire_at=? WHERE id=?",
                      (token, time.time() + ttl, account_id))
    except Exception as e:
        print(f"[save token cache] {e}")


def start_client(account_id: int):
    """启动/重启某账号的闲鱼客户端"""
    with tx() as c:
        acc = c.execute("SELECT * FROM xianyu_accounts WHERE id=?", (account_id,)).fetchone()
    if not acc or not acc["cookie"]:
        return False, "账号不存在或 Cookie 为空"
    import xianyu_api
    unb = xianyu_api.parse_cookie(acc["cookie"]).get("unb", "")
    if not unb:
        with tx() as c:
            c.execute("UPDATE xianyu_accounts SET token_state='invalid', token_note=?, updated_at=? WHERE id=?",
                      ("Cookie 缺少 unb 字段，请重新导出完整 Cookie", now(), account_id))
        return False, "Cookie 不完整（缺少 unb），请重新导出完整 Cookie"
    dev = (acc["device_id"] or "").strip()
    if not dev:
        dev = xianyu_live.gen_device_id(unb)
        with tx() as c:
            c.execute("UPDATE xianyu_accounts SET device_id=? WHERE id=?", (dev, account_id))
    with CLIENTS_LOCK:
        old = CLIENTS.get(account_id)
        if old:
            old.stop()
        client = xianyu_live.XianyuClient(
            account_id, acc["cookie"], _on_xianyu_message, _on_xianyu_status,
            device_id=dev, on_cookie=_on_xianyu_cookie,
            get_token_cache=lambda: _get_token_cache(account_id, unb, dev),
            save_token_cache=lambda tok: _save_token_cache(account_id, tok))
        CLIENTS[account_id] = client
    with tx() as c:
        c.execute("UPDATE xianyu_accounts SET status='online', live_status='connecting', updated_at=? WHERE id=?",
                  (now(), account_id))
    client.start()
    return True, "已启动"


def stop_client(account_id: int):
    with CLIENTS_LOCK:
        client = CLIENTS.pop(account_id, None)
    if client:
        client.stop()
    with tx() as c:
        c.execute("UPDATE xianyu_accounts SET live_status='offline', status='offline' WHERE id=?", (account_id,))
    return True


def get_client_status(account_id: int):
    client = CLIENTS.get(account_id)
    if not client:
        return {"online": False, "status": "offline", "error": ""}
    return {"online": client.status == "online", "status": client.status,
            "error": client.last_error[:200]}


@app.post("/api/accounts/qr/generate")
def qr_generate(request: Request):
    """生成扫码登录二维码，返回 qr_id 和 base64 图片"""
    require_user(request)
    qr_id, qr_b64, err = xianyu_qr.generate()
    if err:
        raise HTTPException(500, err)
    return {"ok": True, "qr_id": qr_id, "image": "data:image/png;base64," + qr_b64}


@app.post("/api/accounts/qr/query")
def qr_query(d: dict, request: Request):
    """轮询扫码状态；确认后自动把账号存入数据库"""
    u = require_user(request)
    qr_id = (d or {}).get("qr_id", "")
    if not qr_id:
        raise HTTPException(400, "缺少 qr_id")
    result = xianyu_qr.query(qr_id)
    if result["status"] == "confirmed":
        nickname = result.get("nickname") or ""
        cookie = result.get("cookie", "")
        with tx() as c:
            cur = c.execute("""INSERT INTO xianyu_accounts(alias,account,cookie,status,note,created_at,updated_at,owner_id)
                          VALUES(?,?,?,?,?,?,?,?)""",
                            (nickname or "扫码登录账号", nickname, cookie, "online",
                             "扫码登录自动添加", now(), now(), u["id"]))
            new_id = cur.lastrowid
            log(c, "account", f"扫码登录成功，添加闲鱼账号 [{nickname or '未获取到昵称'}]", owner_id=u["id"])
        if cookie:
            stop_client(new_id)
            start_client(new_id)   # 扫码后自动开始监听
    return result


# ================= 商品：从闲鱼账号拉取 =================
@app.post("/api/products/fetch")
def fetch_products(d: dict, request: Request):
    """从指定闲鱼账号拉取在售商品入库；只显示在售，下架的自动移除。
    body: {account_id, max_pages}
    """
    u = require_user(request)
    aid = int((d or {}).get("account_id") or 0)
    max_pages = int((d or {}).get("max_pages") or 10)
    if not aid:
        raise HTTPException(400, "请先选择闲鱼账号")
    with tx() as c:
        if not can_touch(c, "xianyu_accounts", aid, u):
            raise HTTPException(403, "无权使用此账号")
        acc = c.execute("SELECT * FROM xianyu_accounts WHERE id=?", (aid,)).fetchone()
    if not acc or not acc["cookie"]:
        raise HTTPException(400, "该账号 Cookie 为空，请先登录")
    res = xianyu_api.fetch_all_items(acc["cookie"], max_pages=max_pages)
    if not res.get("ok"):
        return {"ok": False, "msg": res.get("error", "拉取失败"), "added": 0, "removed": 0}
    # 回写刷新后的 Cookie（含 last_token_at，长连接也同步更新）
    _save_refreshed_cookie(aid, acc["cookie"], res.get("cookie_str"))
    # 入库：增量 upsert + 下架标记
    added, updated, item_ids = 0, 0, set()
    with tx() as c:
        for it in res["items"]:
            item_ids.add(it["item_id"])
            exist = c.execute("SELECT id FROM products WHERE item_id=? AND account_id=?",
                              (it["item_id"], aid)).fetchone()
            if exist:
                c.execute("""UPDATE products SET name=?,price=?,image=?,xianyu_status='onsale',
                             source='xianyu',updated_at=? WHERE id=?""",
                          (it["title"], float(it["price"] or 0), it["image"], now(), exist["id"]))
                updated += 1
            else:
                c.execute("""INSERT INTO products(name,price,spec,delivery_type,card_group,status,
                             created_at,owner_id,item_id,account_id,image,source,xianyu_status)
                             VALUES(?,?,'','code','','on',?,?,?,?,?,'xianyu','onsale')""",
                          (it["title"] or "闲鱼商品", float(it["price"] or 0),
                           now(), u["id"], it["item_id"], aid, it["image"]))
                added += 1
        # 本次没拉到的商品 → 标记下架（保留数据，前端可过滤）
        # 安全兜底：一件都没拉到时不做下架标记，避免接口抖动/索引延迟误清
        removed = 0
        if res["items"]:
            for row in c.execute("SELECT id,item_id FROM products WHERE account_id=? AND source='xianyu' AND xianyu_status='onsale'",
                                 (aid,)).fetchall():
                if row["item_id"] and row["item_id"] not in item_ids:
                    c.execute("UPDATE products SET xianyu_status='offline' WHERE id=?", (row["id"],))
                    removed += 1
        log(c, "product", f"从闲鱼账号 #{aid} 拉取商品：新增{added}，更新{updated}，下架{removed}", owner_id=u["id"])
    return {"ok": True, "added": added, "updated": updated,
            "removed": removed, "total": len(res["items"]),
            "msg": f"拉取完成：新增{added}，更新{updated}，下架{removed}"}


@app.get("/api/products/fetch/status")
def fetch_status(request: Request):
    """各账号商品同步状态概览（按归属过滤，普通用户看不到别人的统计）"""
    u = require_user(request)
    owner = owner_of(u)
    ow = " AND owner_id=?" if owner is not None else ""
    oa = (owner,) if owner is not None else ()
    with tx() as c:
        stats = rows(c, """SELECT account_id, COUNT(*) total,
                          SUM(xianyu_status='onsale') onsale,
                          SUM(xianyu_status='offline') offline
                          FROM products WHERE source='xianyu'""" + ow + " GROUP BY account_id", oa)
    return stats


# ================= 闲鱼客户端（服务器电脑端）=================
@app.post("/api/live/start")
def live_start(d: dict, request: Request):
    u = require_user(request)
    aid = int((d or {}).get("account_id") or 0)
    with tx() as c:
        if not can_touch(c, "xianyu_accounts", aid, u):
            raise HTTPException(403, "无权操作此账号")
    ok, msg = start_client(aid)
    return {"ok": ok, "msg": msg}


@app.post("/api/live/stop")
def live_stop(d: dict, request: Request):
    u = require_user(request)
    aid = int((d or {}).get("account_id") or 0)
    with tx() as c:
        if not can_touch(c, "xianyu_accounts", aid, u):
            raise HTTPException(403, "无权操作此账号")
    stop_client(aid)
    return {"ok": True, "msg": "已停止"}


@app.get("/api/live/status")
def live_status(request: Request):
    u = require_user(request)
    with tx() as c:
        accs = visible(c, "xianyu_accounts", u, order="ORDER BY id DESC")
    out = []
    for a in accs:
        st = get_client_status(a["id"])
        out.append({"id": a["id"], "alias": a["alias"], "account": a["account"],
                    "live_status": st["status"], "error": st["error"]})
    return out


@app.get("/api/chat/sessions")
def chat_sessions(request: Request):
    """会话列表：每个 chat_id 取最后一条消息，带未读数与所属账号"""
    u = require_user(request)
    owner = owner_of(u)
    ow = " AND owner_id=?" if owner is not None else ""
    args = (owner,) if owner is not None else ()
    with tx() as c:
        sql = f"""
        SELECT m.session_id, m.buyer, m.nick, m.content AS last_content,
               m.created_at AS last_at, m.msg_type, m.account_id,
               (SELECT a.alias FROM xianyu_accounts a WHERE a.id=m.account_id) AS account_name,
               (SELECT COUNT(*) FROM messages y WHERE y.session_id=m.session_id) AS cnt,
               (SELECT COUNT(*) FROM messages x WHERE x.session_id=m.session_id
                 AND x.direction='in' AND x.is_read=0
                 AND x.account_id NOT IN (SELECT id FROM xianyu_accounts WHERE notify_off=1){ow}) AS unread
        FROM messages m
        JOIN (SELECT session_id, MAX(id) mid FROM messages
              WHERE session_id!=''{ow} GROUP BY session_id) t ON t.mid=m.id
        ORDER BY m.id DESC LIMIT 100"""
        return rows(c, sql, args + args)


@app.get("/api/chat/messages")
def chat_messages(request: Request, session_id: str = "", limit: int = 100):
    u = require_user(request)
    with tx() as c:
        msgs = visible(c, "messages", u,
                       where="session_id=?", args=(session_id,),
                       order=f"ORDER BY id DESC LIMIT {int(limit)}")
        # 标记为已读（仅本人/管理员的会话）
        owner = owner_of(u)
        if owner is None:
            c.execute("UPDATE messages SET is_read=1 WHERE session_id=? AND direction='in'", (session_id,))
        else:
            c.execute("UPDATE messages SET is_read=1 WHERE session_id=? AND direction='in' AND owner_id=?",
                      (session_id, owner))
    return list(reversed(msgs))


@app.post("/api/chat/send")
def chat_send(d: dict, request: Request):
    """网页手动回复买家"""
    u = require_user(request)
    session_id = (d or {}).get("session_id", "")
    content = (d or {}).get("content", "")
    if not session_id or not content:
        raise HTTPException(400, "缺少会话或内容")
    with tx() as c:
        last = c.execute("""SELECT * FROM messages WHERE session_id=? AND direction='in' AND sender_id!=''
                            ORDER BY id DESC LIMIT 1""", (session_id,)).fetchone()
        if not last:
            last = c.execute("""SELECT * FROM messages WHERE session_id=?
                                ORDER BY id DESC LIMIT 1""", (session_id,)).fetchone()
    if not last:
        raise HTTPException(404, "未找到该会话的买家信息")
    # 越权防护：会话必须属于当前用户（管理员除外），否则可构造 session_id 代别人发消息
    if not u.get("is_admin") and last["owner_id"] and last["owner_id"] != u["id"]:
        raise HTTPException(403, "无权操作此会话")
    aid = last["account_id"] or 0
    client = CLIENTS.get(aid)
    if not client or client.status != "online":
        return {"ok": False, "msg": "该闲鱼账号未在线，消息已存入但无法发送"}
    # 发送目标用平台真实会话 cid（避免 buyer_id 硬凑的空会话导致买家看不到）。
    # 落库 session_id 仍用前端原值，保持网页会话列表一致。
    send_cid = session_id
    try:
        real_cid = client.ensure_real_chat_id(last["sender_id"], last["item_id"] or "")
        if real_cid:
            send_cid = real_cid
    except Exception:
        pass
    ok, err = client.send_text(send_cid, last["sender_id"], content)
    if ok:
        with tx() as c:
            c.execute("""INSERT INTO messages(session_id,buyer,direction,content,reply_type,
                         created_at,owner_id,sender_id,nick,item_id,account_id,is_read)
                         VALUES(?,?,'out',?,'manual',?,?,?,?,?,?,1)""",
                      (session_id, last["buyer"], content, now(),
                       last["owner_id"] if last["owner_id"] else u["id"], "",
                       last["nick"], last["item_id"], aid))
    return {"ok": ok, "msg": err or "已发送"}


# ================= 仪表盘 =================
@app.get("/api/dashboard")
def dashboard(request: Request):
    u = require_user(request)
    owner = owner_of(u)
    ow = (" AND owner_id=?") if owner is not None else ""
    oa = (owner,) if owner is not None else ()
    with tx() as c:
        today = datetime.now().strftime("%Y-%m-%d")
        d = {
            "revenue": c.execute("SELECT COALESCE(SUM(price),0) FROM orders WHERE status='shipped'"+ow, oa).fetchone()[0],
            "today_revenue": c.execute("SELECT COALESCE(SUM(price),0) FROM orders WHERE status='shipped' AND shipped_at LIKE ?"+ow, (today+"%",)+oa).fetchone()[0],
            "orders": c.execute("SELECT COUNT(*) FROM orders WHERE 1=1"+ow, oa).fetchone()[0],
            "today_orders": c.execute("SELECT COUNT(*) FROM orders WHERE created_at LIKE ?"+ow, (today+"%",)+oa).fetchone()[0],
            "cards_unused": c.execute("SELECT COUNT(*) FROM cards WHERE enabled=1 AND (type!='code' OR status='unused')"+ow, oa).fetchone()[0],
            "cards_used": c.execute("SELECT COUNT(*) FROM cards WHERE type='code' AND status='used'"+ow, oa).fetchone()[0],
            # 卡密有数量上限，卡券无上限：分开统计，看板才不会误导
            "codes_unused": c.execute("SELECT COUNT(*) FROM cards WHERE type='code' AND status='unused' AND enabled=1"+ow, oa).fetchone()[0],
            "codes_used": c.execute("SELECT COUNT(*) FROM cards WHERE type='code' AND status='used'"+ow, oa).fetchone()[0],
            "cards_active": c.execute("SELECT COUNT(*) FROM cards WHERE type!='code' AND enabled=1"+ow, oa).fetchone()[0],
            "products": c.execute("SELECT COUNT(*) FROM products WHERE status='on'"+ow, oa).fetchone()[0],
            "auto_reply": (c.execute("SELECT value FROM settings WHERE key='auto_reply'"+ow, oa).fetchone() or ["on"])[0],
            "auto_delivery": (c.execute("SELECT value FROM settings WHERE key='auto_delivery'"+ow, oa).fetchone() or ["on"])[0],
            "recent_orders": rows(c, "SELECT * FROM orders WHERE 1=1"+ow+" ORDER BY id DESC LIMIT 6", oa),
            "recent_logs": rows(c, "SELECT * FROM logs WHERE 1=1"+ow+" ORDER BY id DESC LIMIT 8", oa),
            "low_stock": rows(c, "SELECT group_name,COUNT(*) n FROM cards WHERE status='unused' AND type='code'"+ow+" GROUP BY group_name HAVING n<=3", oa),
        }
        d["is_admin"] = bool(u.get("is_admin"))
        return d


# ================= 商品 =================
@app.get("/api/products")
def get_products(request: Request):
    u = require_user(request)
    with tx() as c:
        return visible(c, "products", u, order="ORDER BY id DESC")


@app.post("/api/products")
def add_product(p: ProductIn, request: Request):
    u = require_user(request)
    with tx() as c:
        c.execute("""INSERT INTO products(name,price,spec,delivery_type,delivery_content,card_group,card_id,
                     auto_ship,auto_confirm,auto_rate,only_card,multi_quantity_delivery,delay_min,delay_max,status,created_at,owner_id)
                     VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                  (p.name, p.price, p.spec, p.delivery_type, p.delivery_content, p.card_group,
                   p.card_id, p.auto_ship, p.auto_confirm, p.auto_rate, p.only_card,
                   p.multi_quantity_delivery, p.delay_min, p.delay_max, p.status, now(), u["id"]))
        log(c, "product", f"新增商品：{p.name}", owner_id=u["id"])
        return {"ok": True, "id": c.execute("SELECT last_insert_rowid()").fetchone()[0]}


@app.put("/api/products/{pid}")
def upd_product(pid: int, p: ProductIn, request: Request):
    u = require_user(request)
    with tx() as c:
        if not can_touch(c, "products", pid, u):
            raise HTTPException(403, "无权操作此商品")
        c.execute("""UPDATE products SET name=?,price=?,spec=?,delivery_type=?,delivery_content=?,
                     card_group=?,card_id=?,auto_ship=?,auto_confirm=?,auto_rate=?,only_card=?,
                     multi_quantity_delivery=?,delay_min=?,delay_max=?,status=? WHERE id=?""",
                  (p.name, p.price, p.spec, p.delivery_type, p.delivery_content, p.card_group,
                   p.card_id, p.auto_ship, p.auto_confirm, p.auto_rate, p.only_card,
                   p.multi_quantity_delivery, p.delay_min, p.delay_max, p.status, pid))
        return {"ok": True}


@app.get("/api/products/{pid}/platform-detail")
def product_platform_detail(pid: int, request: Request):
    """只读：拉取闲鱼平台上该商品的真实编辑详情（标题/详情/价格/图片/库存/运费）。

    这是平台数据的「权威来源」。本地商品表只是镜像，本地改名不会改平台。
    本接口绝不写平台，仅用于编辑弹窗展示平台当前信息。
    """
    u = require_user(request)
    with tx() as c:
        if not can_touch(c, "products", pid, u):
            raise HTTPException(403, "无权操作此商品")
        p = c.execute("SELECT * FROM products WHERE id=?", (pid,)).fetchone()
        if not p:
            raise HTTPException(404, "商品不存在")
        if not p["item_id"]:
            return {"ok": False, "manual": True, "error": "手动新增的商品不在闲鱼平台，无需同步"}
        acc = c.execute("SELECT * FROM xianyu_accounts WHERE id=?",
                        (p["account_id"],)).fetchone() if p["account_id"] else None
    if not acc or not acc["cookie"]:
        return {"ok": False, "error": "未找到该商品绑定的闲鱼账号或 Cookie 为空，请先在账号管理登录"}
    r = xianyu_item.fetch_detail(acc["cookie"], p["item_id"])
    _save_refreshed_cookie(acc["id"], acc["cookie"], r.get("cookie_str"))
    if not r.get("ok"):
        return {"ok": False, "error": r.get("error", "拉取平台详情失败")}
    return {"ok": True, "form": r["form"], "kind": r.get("kind", ""),
            "account_alias": acc["alias"], "account_id": acc["id"]}


class PlatformEditIn(BaseModel):
    confirm: bool = False
    changes: dict = {}


@app.post("/api/products/{pid}/platform-edit")
def product_platform_edit(pid: int, d: PlatformEditIn, request: Request):
    """写回平台：把用户在编辑弹窗里真正改动的平台字段提交到闲鱼。

    安全约束（实测个人号 edit 会把售罄商品补库存，故必须严格）：
    - 必须显式 confirm=true 且 changes 非空，绝不静默写平台；
    - 只允许平台字段：title / description / price / original_price / images /
      shipping_method / postage / support_pickup；发货策略不写平台；
    - 提交前重新拉快照做 diff，无改动直接返回 no_change；
    - 成功后重新同步该账号商品，刷新本地镜像。
    """
    u = require_user(request)
    allowed = {"title", "description", "price", "original_price", "images",
               "shipping_method", "postage", "support_pickup"}
    if not d.confirm:
        raise HTTPException(400, "写回平台需要二次确认（confirm=true）")
    changes = {k: v for k, v in (d.changes or {}).items() if k in allowed}
    if not changes:
        raise HTTPException(400, "没有需要写回平台的字段")
    with tx() as c:
        if not can_touch(c, "products", pid, u):
            raise HTTPException(403, "无权操作此商品")
        p = c.execute("SELECT * FROM products WHERE id=?", (pid,)).fetchone()
        if not p:
            raise HTTPException(404, "商品不存在")
        if not p["item_id"]:
            raise HTTPException(400, "手动新增的商品不在闲鱼平台")
        acc = c.execute("SELECT * FROM xianyu_accounts WHERE id=?",
                        (p["account_id"],)).fetchone() if p["account_id"] else None
    if not acc or not acc["cookie"]:
        raise HTTPException(400, "未找到该商品绑定的闲鱼账号或 Cookie 为空")
    r = xianyu_item.submit_edit(acc["cookie"], p["item_id"], changes,
                                account_id=acc["id"])
    _save_refreshed_cookie(acc["id"], acc["cookie"], r.get("cookie_str"))
    if not r.get("ok"):
        return {"ok": False, "msg": r.get("error", "写回平台失败")}
    if r.get("no_change"):
        return {"ok": True, "no_change": True, "msg": r.get("msg", "与平台一致，未提交")}
    # 写回成功后重新拉取该账号商品，刷新本地镜像（GH：编辑后必须重同步）
    try:
        sync = xianyu_api.fetch_all_items(acc["cookie"], max_pages=3)
        if sync.get("ok"):
            _save_refreshed_cookie(acc["id"], acc["cookie"], sync.get("cookie_str"))
            with tx() as c:
                for it in sync["items"]:
                    if it["item_id"] != p["item_id"]:
                        continue
                    c.execute("""UPDATE products SET name=?,price=?,image=?,xianyu_status='onsale',
                                 updated_at=? WHERE id=?""",
                              (it["title"], float(it["price"] or 0), it["image"], now(), pid))
    except Exception as e:
        print(f"[platform-edit resync] {e}")
    with tx() as c:
        log(c, "product", f"商品 [{p['name']}] 写回闲鱼平台：{r.get('msg','')}"[:180],
            owner_id=u["id"])
    return {"ok": True, "msg": r.get("msg", "已写回平台"), "changed": r.get("changed", [])}


@app.patch("/api/products/{pid}/strategy")
def set_product_strategy(pid: int, d: ProductStrategyIn, request: Request):
    """商品列表行内直接改发货策略：自动发货 / 自动确认 / 自动评价 / 只发卡券 /
    延迟区间 / 绑定卡券或卡密分组。只更新传了的字段，前端无需整页刷新。"""
    u = require_user(request)
    with tx() as c:
        if not can_touch(c, "products", pid, u):
            raise HTTPException(403, "无权操作此商品")
        old = c.execute("SELECT * FROM products WHERE id=?", (pid,)).fetchone()
        if not old:
            raise HTTPException(404, "商品不存在")
        patch = d.model_dump(exclude_none=True) if hasattr(d, "model_dump") else d.dict(exclude_none=True)
        if not patch:
            return {"ok": True}
        # 发货方式联动：选了卡券就清分组，选了分组就清卡券，避免两套配置打架
        if "delivery_type" in patch:
            dt = patch["delivery_type"]
            if dt not in ("code", "card", "fixed"):
                raise HTTPException(400, "发货方式只能是 code / card / fixed")
            if dt == "code":
                patch["card_id"] = 0
            elif dt == "card":
                patch["card_group"] = ""
            else:
                patch["card_id"] = 0
                patch["card_group"] = ""
        for k in ("delay_min", "delay_max"):
            if k in patch:
                patch[k] = max(0, min(int(patch[k]), 3600))
        if "delay_min" in patch and "delay_max" in patch and patch["delay_max"] and patch["delay_max"] < patch["delay_min"]:
            patch["delay_max"] = patch["delay_min"]
        sets = ",".join(f"{k}=?" for k in patch)
        c.execute(f"UPDATE products SET {sets} WHERE id=?", (*patch.values(), pid))
        log(c, "product", f"商品 [{old['name']}] 策略更新：{', '.join(patch.keys())}", owner_id=u["id"])
        row = c.execute("SELECT * FROM products WHERE id=?", (pid,)).fetchone()
        return {"ok": True, "product": dict(row)}


@app.post("/api/products/{pid}/auto-ship")
def toggle_auto_ship(pid: int, d: dict, request: Request):
    """单商品自动发货开关"""
    u = require_user(request)
    on = 1 if int(d.get("on", 1)) else 0
    with tx() as c:
        if not can_touch(c, "products", pid, u):
            raise HTTPException(403, "无权操作此商品")
        c.execute("UPDATE products SET auto_ship=? WHERE id=?", (on, pid))
        row = c.execute("SELECT name FROM products WHERE id=?", (pid,)).fetchone()
        log(c, "product", f"商品 [{row['name'] if row else pid}] 自动发货：{'开启' if on else '关闭'}",
            owner_id=u["id"])
        return {"ok": True, "auto_ship": on}


@app.delete("/api/products/{pid}")
def del_product(pid: int, request: Request):
    u = require_user(request)
    with tx() as c:
        if not can_touch(c, "products", pid, u):
            raise HTTPException(403, "无权操作此商品")
        c.execute("DELETE FROM products WHERE id=?", (pid,))
        return {"ok": True}


# ================= 卡券（卡密 / 纯文字 / 图片 / 图文） =================
CARD_TYPES = ("code", "text", "image", "rich")
CARD_TYPE_NAMES = {"code": "卡密", "text": "文字卡券", "image": "图片卡券", "rich": "图文卡券"}
MAX_CARD_IMAGES = 2          # 卡券图片上限：2 张
# 发货话术里的卡密占位符：{card} {code} {卡密} {卡号} {券码} {内容}
_TMPL_RE = re.compile(r"\{(?:card|code|卡密|卡号|券码|内容)\}", re.I)
TMPL_HINT = "支持占位符 {card}；不写占位符时会自动「话术 + 空行 + 卡密」拼接"


def render_card_text(tpl, value):
    """把发货话术和卡密拼成最终发送文本。

    - 话术为空：只发卡密
    - 话术含占位符：把 {card}/{卡密} 等替换成卡密
    - 话术不含占位符：话术在前、卡密在后，中间空一行（文字+卡密）
    """
    tpl = (tpl or "").strip()
    value = (value or "").strip()
    if not tpl:
        return value
    if not value:
        return tpl
    if _TMPL_RE.search(tpl):
        return _TMPL_RE.sub(lambda m: value, tpl)
    return f"{tpl}\n\n{value}"


def _card_template(c, card):
    """取某条卡密的发货话术：单条/单批优先，其次所属分组。"""
    tpl = ""
    if "text_template" in card.keys():
        tpl = (card["text_template"] or "").strip()
    if not tpl:
        g = c.execute("SELECT text_template FROM card_groups WHERE name=? AND owner_id=?",
                      (card["group_name"], card["owner_id"])).fetchone()
        if g:
            tpl = (g["text_template"] or "").strip()
    return tpl


def _ensure_group(c, u, name, tpl=""):
    """保证分组存在；若分组还没有话术且本次填了，则顺手设为分组默认话术。

    优先匹配归属正确的那条：历史库可能同时存在「owner_id=本人」和「owner_id=NULL」
    的同名分组，直接把 NULL 那条回填会撞 (owner_id,name) 唯一索引导致 500。
    """
    g = c.execute("""SELECT * FROM card_groups
                     WHERE name=? AND (owner_id=? OR owner_id IS NULL)
                     ORDER BY CASE WHEN owner_id=? THEN 0 ELSE 1 END, id LIMIT 1""",
                  (name, u["id"], u["id"])).fetchone()
    if not g:
        c.execute("INSERT INTO card_groups(name,text_template,remark,created_at,owner_id) VALUES(?,?,'',?,?)",
                  (name, (tpl or "").strip(), now(), u["id"]))
        return
    if g["owner_id"] is None:
        dup = c.execute("SELECT id FROM card_groups WHERE name=? AND owner_id=? AND id<>?",
                        (name, u["id"], g["id"])).fetchone()
        if dup:
            # 已有归属正确的同名分组：把话术并过去，删掉无主的重复记录
            if tpl:
                c.execute("""UPDATE card_groups SET text_template=?
                             WHERE id=? AND (text_template IS NULL OR text_template='')""",
                          (tpl.strip(), dup["id"]))
            c.execute("DELETE FROM card_groups WHERE id=?", (g["id"],))
            g = c.execute("SELECT * FROM card_groups WHERE id=?", (dup["id"],)).fetchone()
        else:
            c.execute("UPDATE card_groups SET owner_id=? WHERE id=?", (u["id"], g["id"]))
    if tpl and not (g["text_template"] or "").strip():
        c.execute("UPDATE card_groups SET text_template=? WHERE id=?", (tpl.strip(), g["id"]))


def _norm_card(d: "CardIn"):
    """校验并规整卡券入参，返回 (type, code, content, images)。"""
    t = (d.type or "code").lower()
    if t not in CARD_TYPES:
        raise HTTPException(400, "卡券类型只能是 code / text / image / rich")
    code = (d.code or "").strip()
    content = (d.content or "").strip()
    images = [str(x).strip() for x in (d.images or []) if str(x).strip()]
    # 兼容：图片地址误填在 content 里
    if t in ("image", "rich") and not images:
        images = [ln.strip() for ln in content.splitlines() if ln.strip().startswith(("http://", "https://", "/static/"))]
        if t == "image":
            content = ""
    if len(images) > MAX_CARD_IMAGES:
        raise HTTPException(400, f"卡券图片最多 {MAX_CARD_IMAGES} 张")
    if t == "code" and not code:
        raise HTTPException(400, "卡密内容不能为空（一行一条）")
    if t in ("text", "rich") and not content:
        raise HTTPException(400, "请填写卡券文字内容")
    if t in ("image", "rich") and not images:
        raise HTTPException(400, f"请至少上传 1 张图片（最多 {MAX_CARD_IMAGES} 张）")
    return t, code, content, images


@app.get("/api/cards")
def get_cards(request: Request, group: Optional[str] = None, status: Optional[str] = None,
              type: Optional[str] = None, limit: int = 300):
    u = require_user(request)
    where, args = "1=1", []
    if group:
        where += " AND group_name=?"; args.append(group)
    if status:
        where += " AND status=?"; args.append(status)
    if type:
        where += " AND type=?"; args.append(type)
    with tx() as c:
        return visible(c, "cards", u, where=where, args=tuple(args),
                       order=f"ORDER BY id DESC LIMIT {max(1, min(int(limit), 2000))}")


@app.get("/api/card_groups")
def card_groups(request: Request):
    """卡密分组列表：分组名 + 发货话术 + 库存统计。

    一个分组 = 一个卡密池 + 一段固定话术。商品按分组名取卡密，
    每发一条卡密，都会把该分组的话术一起发出去（文字+卡密）。
    """
    u = require_user(request)
    owner = owner_of(u)
    ow = (" AND owner_id=?") if owner is not None else ""
    oa = (owner,) if owner is not None else ()
    with tx() as c:
        gs = rows(c, f"SELECT * FROM card_groups WHERE 1=1{ow} ORDER BY id", oa)
        # 同名分组只显示一条（历史脏数据 / 多 owner 同名），优先保留设了话术的那条。
        # 前端按名字关联卡密，重复记录会让列表出现一堆一模一样的分组。
        merged = {}
        for g in gs:
            prev = merged.get(g["name"])
            if prev is None or (not (prev["text_template"] or "").strip()
                                and (g["text_template"] or "").strip()):
                merged[g["name"]] = g
        gs = list(merged.values())
        stats = rows(c, f"""SELECT group_name,
                          SUM(CASE WHEN type='code' AND status='unused' THEN 1 ELSE 0 END) code_unused,
                          SUM(CASE WHEN type='code' AND status='used' THEN 1 ELSE 0 END) code_used,
                          SUM(CASE WHEN type!='code' AND enabled=1 THEN 1 ELSE 0 END) card_total,
                          COUNT(*) total
                          FROM cards WHERE 1=1{ow} GROUP BY group_name""", oa)
        smap = {s["group_name"]: s for s in stats}
        # 历史数据里可能存在「有卡密但没分组记录」的分组，补一条兜底
        known = {g["name"] for g in gs}
        for name, s in smap.items():
            if name not in known:
                gs.append({"id": 0, "name": name, "text_template": "", "remark": "",
                           "created_at": "", "owner_id": owner})
        out = []
        for g in gs:
            s = smap.get(g["name"], {})
            g = dict(g)
            g["group_name"] = g["name"]
            g["code_unused"] = int(s.get("code_unused") or 0)
            g["code_used"] = int(s.get("code_used") or 0)
            g["card_total"] = int(s.get("card_total") or 0)
            g["total"] = int(s.get("total") or 0)
            g["unused"] = g["code_unused"]
            g["used"] = g["code_used"]
            out.append(g)
        return out


@app.post("/api/card_groups")
def add_card_group(d: CardGroupIn, request: Request):
    """新增分组（可同时设置发货话术）。同名分组直接更新话术。"""
    u = require_user(request)
    name = (d.name or "").strip()
    if not name:
        raise HTTPException(400, "请填写分组名")
    with tx() as c:
        old = c.execute("SELECT * FROM card_groups WHERE name=? AND (owner_id=? OR owner_id IS NULL) "
                        "ORDER BY id LIMIT 1", (name, u["id"])).fetchone()
        if old:
            if old["owner_id"] is None:
                c.execute("UPDATE card_groups SET owner_id=? WHERE id=?", (u["id"], old["id"]))
            c.execute("UPDATE card_groups SET text_template=?,remark=? WHERE id=?",
                      ((d.text_template or "").strip(), (d.remark or "").strip(), old["id"]))
            return {"ok": True, "id": old["id"], "updated": True}
        c.execute("INSERT INTO card_groups(name,text_template,remark,created_at,owner_id) VALUES(?,?,?,?,?)",
                  (name, (d.text_template or "").strip(), (d.remark or "").strip(), now(), u["id"]))
        return {"ok": True, "id": c.execute("SELECT last_insert_rowid()").fetchone()[0], "updated": False}


@app.put("/api/card_groups/{gid}")
def upd_card_group(gid: int, d: CardGroupIn, request: Request):
    """编辑分组：改名会同步该分组下所有卡密，避免分组对不上商品。"""
    u = require_user(request)
    name = (d.name or "").strip()
    if not name:
        raise HTTPException(400, "请填写分组名")
    with tx() as c:
        if not can_touch(c, "card_groups", gid, u):
            raise HTTPException(403, "无权操作此分组")
        old = c.execute("SELECT * FROM card_groups WHERE id=?", (gid,)).fetchone()
        if name != old["name"]:
            dup = c.execute("SELECT 1 FROM card_groups WHERE name=? AND owner_id=? AND id!=?",
                            (name, old["owner_id"], gid)).fetchone()
            if dup:
                raise HTTPException(400, "已存在同名分组")
            c.execute("UPDATE cards SET group_name=? WHERE group_name=? AND owner_id=?",
                      (name, old["name"], old["owner_id"]))
            c.execute("UPDATE products SET card_group=? WHERE card_group=? AND owner_id=?",
                      (name, old["name"], old["owner_id"]))
        c.execute("UPDATE card_groups SET name=?,text_template=?,remark=? WHERE id=?",
                  (name, (d.text_template or "").strip(), (d.remark or "").strip(), gid))
        return {"ok": True}


@app.delete("/api/card_groups/{gid}")
def del_card_group(gid: int, request: Request, force: int = 0):
    """删除分组：默认分组下还有内容时拒绝；force=1 连同该分组下全部卡密/卡券一起删。"""
    u = require_user(request)
    with tx() as c:
        if not can_touch(c, "card_groups", gid, u):
            raise HTTPException(403, "无权操作此分组")
        g = c.execute("SELECT * FROM card_groups WHERE id=?", (gid,)).fetchone()
        if not g:
            raise HTTPException(404, "分组不存在")
        # 统计只认当前用户的数据，避免误删他人同名分组内容
        where = "group_name=? AND owner_id=?"
        args = (g["name"], u["id"])
        n = c.execute(f"SELECT COUNT(*) FROM cards WHERE {where}", args).fetchone()[0]
        if n and not force:
            nc = c.execute(f"SELECT COUNT(*) FROM cards WHERE {where} AND type='code'", args).fetchone()[0]
            detail = []
            if nc: detail.append(f"卡密 {nc} 条")
            if n - nc: detail.append(f"卡券 {n - nc} 条")
            raise HTTPException(400, f"该分组下还有 {'、'.join(detail)}，请先删除，或勾选「连同内容一起删除」")
        if force and n:
            c.execute(f"DELETE FROM cards WHERE {where}", args)
        c.execute("DELETE FROM card_groups WHERE id=?", (gid,))
        return {"ok": True, "deleted_cards": n if force else 0}


@app.post("/api/cards")
def add_card(d: CardIn, request: Request):
    """新增卡券：卡密（有数量）/ 纯文字 / 图片 / 图文（图片最多 2 张）。

    卡密是一行一条、一条一个库存，所以粘贴多行时会拆成多条记录，
    而不是把整段当成一条发出去。
    """
    u = require_user(request)
    t, code, content, images = _norm_card(d)
    group = d.group_name.strip() or d.name.strip() or ("默认" if t != "code" else "")
    if not group:
        raise HTTPException(400, "请填写分组名")
    tpl = (d.text_template or "").strip()
    with tx() as c:
        _ensure_group(c, u, group, tpl)
        if t == "code":
            lines, seen, added, skip = [ln.strip() for ln in code.splitlines()], set(), 0, 0
            for one in lines:
                one = one.split(",")[0].strip()
                if not one or one in seen:
                    continue
                seen.add(one)
                if c.execute("SELECT 1 FROM cards WHERE group_name=? AND code=? AND owner_id=?",
                             (group, one, u["id"])).fetchone():
                    skip += 1
                    continue
                c.execute("""INSERT INTO cards(name,group_name,type,code,content,images,status,created_at,
                             owner_id,item_id,delay_seconds,only_card,enabled,text_template)
                             VALUES(?,?,'code',?,'','[]','unused',?,?,?,?,?,?,?)""",
                          (d.name.strip(), group, one, now(), u["id"], d.item_id.strip(),
                           max(0, min(d.delay_seconds, 3600)), 1 if d.only_card else 0,
                           1 if d.enabled else 0, tpl))
                added += 1
            log(c, "card", f"新增卡密 [{group}]：{added} 条"
                           + (f"，跳过重复 {skip}" if skip else "")
                           + ("，已绑定发货话术" if tpl else ""), owner_id=u["id"])
            return {"ok": True, "added": added, "skipped": skip}
        # GH「无需邮寄凭证」：仅纯文字卡券可用，开启后凭证文字随点发货提交、不再发私聊
        use_form = 1 if (t == "text" and d.use_no_logistics_form) else 0
        c.execute("""INSERT INTO cards(name,group_name,type,code,content,images,status,created_at,owner_id,
                     item_id,delay_seconds,only_card,enabled,text_template,use_no_logistics_form)
                     VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                  (d.name.strip(), group, t, "", content,
                   json.dumps(images, ensure_ascii=False),
                   "unused", now(), u["id"], d.item_id.strip(),
                   max(0, min(d.delay_seconds, 3600)), 1 if d.only_card else 0,
                   1 if d.enabled else 0, tpl, use_form))
        log(c, "card", f"新增{CARD_TYPE_NAMES[t]} [{group}]", owner_id=u["id"])
        return {"ok": True, "added": 1, "skipped": 0}


@app.put("/api/cards/{cid}")
def upd_card(cid: int, d: CardIn, request: Request):
    """编辑卡券。卡密是一行一条：第一行改当前这条，多写的行自动追加为新卡密。"""
    u = require_user(request)
    t, code, content, images = _norm_card(d)
    with tx() as c:
        if not can_touch(c, "cards", cid, u):
            raise HTTPException(403, "无权操作此卡券")
        old = c.execute("SELECT * FROM cards WHERE id=?", (cid,)).fetchone()
        if not old:
            raise HTTPException(404, "卡券不存在")
        group = d.group_name.strip() or old["group_name"]
        tpl = (d.text_template or "").strip()
        _ensure_group(c, u, group)
        if t == "code":
            lines = [ln.strip().split(",")[0].strip() for ln in code.splitlines()]
            lines = [x for x in lines if x]
            first = lines[0] if lines else (old["code"] or "")
            c.execute("""UPDATE cards SET name=?,group_name=?,type='code',code=?,content='',images='[]',
                         item_id=?,delay_seconds=?,only_card=?,enabled=?,text_template=? WHERE id=?""",
                      (d.name.strip(), group, first, d.item_id.strip(),
                       max(0, min(d.delay_seconds, 3600)),
                       1 if d.only_card else 0, 1 if d.enabled else 0, tpl, cid))
            added = 0
            for one in lines[1:]:
                if c.execute("SELECT 1 FROM cards WHERE group_name=? AND code=? AND owner_id=?",
                             (group, one, u["id"])).fetchone():
                    continue
                c.execute("""INSERT INTO cards(name,group_name,type,code,content,images,status,created_at,
                             owner_id,item_id,delay_seconds,only_card,enabled,text_template)
                             VALUES(?,?,'code',?,'','[]','unused',?,?,?,?,?,?)""",
                          (d.name.strip(), group, one, now(), u["id"], d.item_id.strip(),
                           max(0, min(d.delay_seconds, 3600)), 1 if d.only_card else 0,
                           1 if d.enabled else 0, tpl))
                added += 1
            return {"ok": True, "added": added}
        use_form = 1 if (t == "text" and d.use_no_logistics_form) else 0
        c.execute("""UPDATE cards SET name=?,group_name=?,type=?,code='',content=?,images=?,item_id=?,
                     delay_seconds=?,only_card=?,enabled=?,text_template=?,use_no_logistics_form=? WHERE id=?""",
                  (d.name.strip(), group, t, content,
                   json.dumps(images, ensure_ascii=False), d.item_id.strip(),
                   max(0, min(d.delay_seconds, 3600)),
                   1 if d.only_card else 0, 1 if d.enabled else 0, tpl, use_form, cid))
        return {"ok": True, "added": 0}


@app.post("/api/upload")
async def upload_image(request: Request, file: UploadFile = File(...)):
    """上传卡券图片到本地静态目录，返回可直接访问的地址。

    限制：仅图片、单张 ≤ 5MB；服务端统一压到最长边 1280、JPEG 85，
    避免图片过大导致发送失败。
    """
    require_user(request)
    raw = await file.read()
    if not raw:
        raise HTTPException(400, "文件为空")
    if len(raw) > 5 * 1024 * 1024:
        raise HTTPException(400, "图片不能超过 5MB")
    try:
        from PIL import Image
        import io
        img = Image.open(io.BytesIO(raw))
        img.load()
    except Exception:
        raise HTTPException(400, "不是有效的图片文件")
    if img.mode in ("RGBA", "LA", "P"):
        bg = Image.new("RGB", img.size, (255, 255, 255))
        img = img.convert("RGBA")
        bg.paste(img, mask=img.split()[-1])
        img = bg
    elif img.mode != "RGB":
        img = img.convert("RGB")
    w, h = img.size
    if max(w, h) > 1280:
        if w >= h:
            img = img.resize((1280, max(1, int(h * 1280 / w))), Image.LANCZOS)
        else:
            img = img.resize((max(1, int(w * 1280 / h)), 1280), Image.LANCZOS)
    up = os.path.join(STATIC, "uploads")
    os.makedirs(up, exist_ok=True)
    name = f"c{int(time.time() * 1000)}_{secrets.token_hex(4)}.jpg"
    img.save(os.path.join(up, name), "JPEG", quality=85, optimize=True)
    return {"ok": True, "url": f"/static/uploads/{name}"}


@app.post("/api/cards/import")
def import_cards(d: CardImport, request: Request):
    """批量导入卡密到分组。

    分组上的话术模板会对该组每条卡密生效；这里填了 text_template 的话，
    只作用于本批导入的卡密（单批覆盖），不影响同组其它批次。
    """
    u = require_user(request)
    added, skip = 0, 0
    group = (d.group_name or "").strip()
    if not group:
        raise HTTPException(400, "请填写分组名")
    tpl = (d.text_template or "").strip()
    with tx() as c:
        _ensure_group(c, u, group, tpl)
        for line in d.codes.splitlines():
            code = line.strip().split(",")[0].strip()
            if not code:
                continue
            if d.idempotent and c.execute("SELECT 1 FROM cards WHERE group_name=? AND code=? AND owner_id=?", (group, code, u["id"])).fetchone():
                skip += 1
                continue
            c.execute("""INSERT INTO cards(group_name,type,code,status,created_at,owner_id,
                         item_id,delay_seconds,only_card,enabled,text_template)
                         VALUES(?,?,?,?,?,?,?,?,?,1,?)""",
                      (group, "code", code, "unused", now(), u["id"],
                       d.item_id.strip(), max(0, min(d.delay_seconds, 3600)),
                       1 if d.only_card else 0, tpl))
            added += 1
        log(c, "card", f"导入卡密到分组 [{group}]：新增 {added}，跳过 {skip}"
                       + ("，本批带发货话术" if tpl else ""), owner_id=u["id"])
    return {"ok": True, "added": added, "skipped": skip}


@app.delete("/api/cards")
def del_cards_bulk(request: Request, group: Optional[str] = None):
    """批量清空卡密（只删 type=code，绝不碰卡券）。

    - 不传 group：删除当前用户全部卡密
    - 传 group：只删该分组下的卡密
    分组记录本身保留，方便继续导入；已发出的订单与卡券不受影响。
    """
    u = require_user(request)
    owner = owner_of(u)
    ow = " AND owner_id=?" if owner is not None else ""
    oa = (owner,) if owner is not None else ()
    where, args = "type='code'", []
    if group is not None and group != "":
        where += " AND group_name=?"; args.append(group)
    where += ow
    args.extend(oa)
    with tx() as c:
        n = c.execute(f"SELECT COUNT(*) FROM cards WHERE {where}", tuple(args)).fetchone()[0]
        c.execute(f"DELETE FROM cards WHERE {where}", tuple(args))
        log(c, "card", f"批量清空卡密 {n} 条" + (f" [分组 {group}]" if group else "（全部）"),
            owner_id=u["id"])
        return {"ok": True, "deleted": n}


@app.delete("/api/cards/{cid}")
def del_card(cid: int, request: Request):
    u = require_user(request)
    with tx() as c:
        if not can_touch(c, "cards", cid, u):
            raise HTTPException(403, "无权操作此卡券")
        c.execute("DELETE FROM cards WHERE id=?", (cid,))
        return {"ok": True}


# ================= 关键词 =================
@app.get("/api/keywords")
def get_keywords(request: Request):
    u = require_user(request)
    with tx() as c:
        return visible(c, "keywords", u, order="ORDER BY priority DESC, id DESC")


@app.post("/api/keywords")
def add_keyword(k: KeywordIn, request: Request):
    u = require_user(request)
    with tx() as c:
        c.execute("INSERT INTO keywords(keyword,reply,match_type,status,priority,created_at,owner_id) VALUES(?,?,?,?,?,?,?)",
                  (k.keyword, k.reply, k.match_type, k.status, k.priority, now(), u["id"]))
        return {"ok": True}


@app.put("/api/keywords/{kid}")
def upd_keyword(kid: int, k: KeywordIn, request: Request):
    u = require_user(request)
    with tx() as c:
        if not can_touch(c, "keywords", kid, u):
            raise HTTPException(403, "无权操作此规则")
        c.execute("UPDATE keywords SET keyword=?,reply=?,match_type=?,status=?,priority=? WHERE id=?",
                  (k.keyword, k.reply, k.match_type, k.status, k.priority, kid))
        return {"ok": True}


@app.delete("/api/keywords/{kid}")
def del_keyword(kid: int, request: Request):
    u = require_user(request)
    with tx() as c:
        if not can_touch(c, "keywords", kid, u):
            raise HTTPException(403, "无权操作此规则")
        c.execute("DELETE FROM keywords WHERE id=?", (kid,))
        return {"ok": True}


# ================= 订单 & 自动发货（核心） =================
@app.get("/api/orders")
def get_orders(request: Request):
    u = require_user(request)
    with tx() as c:
        return visible(c, "orders", u, order="ORDER BY id DESC")


def _take_content(c, product, owner_id, order_no):
    """取本次发货的内容。返回 (card, content, images, error)。

    卡券分四类：
      code  —— 卡密，全文本、一行一条、**有数量上限**，发一条消耗一条
      text  —— 纯文字卡券，**无数量上限**，可重复发
      image —— 图片卡券，1~2 张图，无数量上限，可重复发
      rich  —— 图文卡券，文字 + 1~2 张图，无数量上限，可重复发
    兼容旧的「卡密分组」和「固定内容」两种商品配置。

    卡密发货会带上话术：卡密自身的 text_template 优先，没有就用所属分组的
    text_template，最终拼成「文字 + 卡密」一条消息发给买家。
    """
    card = None
    cid = int(product.get("card_id") or 0)
    if cid:
        card = c.execute("SELECT * FROM cards WHERE id=? AND owner_id=? AND enabled=1",
                         (cid, owner_id)).fetchone()
        if card and card["status"] == "used" and (card["type"] or "code") == "code":
            card = None  # 单张卡密已用掉，回落到分组取新卡
    if not card and product.get("card_group"):
        # 分组取卡：优先 code 卡密（有消耗语义），没有再取该分组的卡券
        # （rich/text/image），避免分组里放的是卡券时误判「库存不足」。
        card = c.execute(
            "SELECT * FROM cards WHERE group_name=? AND status='unused' AND enabled=1 "
            "AND (type='code' OR type IS NULL) AND owner_id=? ORDER BY id LIMIT 1",
            (product["card_group"], owner_id)).fetchone()
        if not card:
            card = c.execute(
                "SELECT * FROM cards WHERE group_name=? AND status='unused' AND enabled=1 "
                "AND type IN ('rich','text','image') AND owner_id=? ORDER BY id LIMIT 1",
                (product["card_group"], owner_id)).fetchone()
    if card:
        ctype = (card["type"] or "code").lower()
        try:
            imgs = json.loads(card["images"] or "[]") if "images" in card.keys() else []
        except Exception:
            imgs = []
        imgs = [u for u in imgs if isinstance(u, str) and u.strip()][:MAX_CARD_IMAGES]
        if ctype == "code":
            raw = (card["code"] or "").strip()
            if not raw:
                return None, "", [], "卡券内容为空，请检查卡密库存"
            tpl = _card_template(c, card)
            val = render_card_text(tpl, raw)
            c.execute("UPDATE cards SET status='used',order_no=?,used_at=? WHERE id=?",
                      (order_no, now(), card["id"]))
            return dict(card), val, [], ""
        val = (card["content"] or "").strip()
        if ctype == "text" and not val:
            return None, "", [], "卡券内容为空，请先填写文字"
        if ctype in ("image", "rich") and not imgs:
            return None, "", [], "卡券没有图片，请先上传（最多 2 张）"
        # 文字/图文卡券：只有模板里写了 {content}/{内容} 才替换，避免话术重复
        tpl = (card["text_template"] or "").strip() if "text_template" in card.keys() else ""
        if tpl and _TMPL_RE.search(tpl):
            val = _TMPL_RE.sub(lambda m: val, tpl)
        return dict(card), val, imgs, ""
    if product.get("delivery_type") == "fixed":
        return None, (product.get("delivery_content") or "").strip(), [], ""
    return None, "", [], f"卡密分组 [{product.get('card_group') or '未设置'}] 库存不足，订单挂起"


def _ship_delay(product, card, account_id=0):
    """计算拟人化发货延迟（秒）。

    取商品的延迟区间与卡券延迟的较大值，再加 0~3 秒随机抖动；
    同一账号 20 秒内连发时自动补足间隔，避免"秒回秒发"被判定机器人。
    上限 10 分钟，防止配置错误导致永远不发货。
    """
    lo = int(product.get("delay_min") or 0)
    hi = int(product.get("delay_max") or 0)
    base = 0
    if hi > 0 and hi >= lo:
        base = random.randint(lo, hi) if hi > lo else hi
    else:
        base = max(lo, hi)
    base += int((card or {}).get("delay_seconds") or 0)
    if base > 0:
        base += random.randint(0, 3)
    # 同账号连续发货间隔
    if account_id:
        with _LAST_SHIP_LOCK:
            last = _LAST_SHIP.get(account_id, 0)
            gap = time.time() - last
        if last and gap < 20:
            base = max(base, int(20 - gap) + random.randint(1, 4))
    return max(0, min(base, 600))


def _mark_ship_time(account_id):
    if not account_id:
        return
    with _LAST_SHIP_LOCK:
        _LAST_SHIP[account_id] = time.time()


def _ship(c, order_no, buyer, product, source, owner_id, *,
          account_id=0, item_id="", buyer_id="", trade_id="", force=False, quantity=1):
    """取卡券 + 落订单（不含平台确认发货与消息发送）。

    返回 (ok, content, msg, meta)
    meta: {ship_mode, need_confirm, card_id, account_id}
    状态约定：
      pending    —— 未取到卡券 / 开关关闭，等人工
      card_sent  —— 卡券已取出待发送，闲鱼订单仍为「待发货」
      shipped    —— 已发货
    """
    exist = c.execute("SELECT * FROM orders WHERE order_no=?", (order_no,)).fetchone()
    # 对齐 GH：已发货/已发卡的订单幂等跳过；退款中/已退款/已关闭的终态订单
    # 绝不发货（GH OrderStatusChecker.check_can_ship：交易关闭/已退款直接拒绝）。
    # 否则拟人延迟窗口内买家退款、或消息重推时，会给已退款单取卡发货、卡券打水漂。
    _DONE_STATUSES = ("shipped", "card_sent", "cancelled", "refunding", "refunded")
    if exist and exist["status"] in _DONE_STATUSES:
        return False, "", "订单已处理或已退款关闭（幂等跳过）", {"ship_mode": exist["ship_mode"] or ""}

    def _park(reason, mode="pending"):
        """登记为待处理订单"""
        if exist:
            c.execute("UPDATE orders SET status='pending', delivery_fail=?, item_id=?, account_id=?, trade_id=?, buyer_id=? WHERE id=?",
                      (reason, item_id or exist["item_id"], account_id, trade_id or exist["trade_id"],
                       buyer_id or exist["buyer_id"], exist["id"]))
        else:
            c.execute("""INSERT INTO orders(order_no,buyer,product_id,product_name,price,status,
                         source,created_at,owner_id,item_id,account_id,trade_id,buyer_id,ship_mode,delivery_fail)
                         VALUES(?,?,?,?,?,'pending',?,?,?,?,?,?,?,'',?)""",
                      (order_no, buyer, product["id"], product["name"], product["price"],
                       source, now(), owner_id, item_id, account_id, trade_id, buyer_id, reason))
        return False, "", reason, {"ship_mode": mode}

    # 全局自动发货总开关
    ar = c.execute("SELECT value FROM settings WHERE key='auto_delivery' AND owner_id=?",
                   (owner_id,)).fetchone()
    if not force and ar and ar[0] == "off":
        return _park("自动发货已关闭，订单挂起待处理")

    # 单商品自动发货开关
    if not force and int(product.get("auto_ship", 1) or 0) == 0:
        return _park("该商品已关闭自动发货，转人工处理")

    # ===== 多数量发货（默认行为：客户拍几件就发几件）=====
    # 买家拍了 N 件：只要是「有数量的卡密」，就循环取 N 张不同卡密，全部通过同一个
    # 真实会话逐条发给买家——不需要任何开关，客户要多少就发多少。
    # 固定内容卡券（text/image/rich/fixed）没有消耗语义、重复发同样内容只会打扰买家，
    # 按 GH 语义退化为 1 张。
    try:
        qty = max(1, int(quantity or 1))
    except Exception:
        qty = 1
    first_card, content, images, err = _take_content(c, product, owner_id, order_no)
    if not content and not images:
        return _park(err or "无可用卡券，订单挂起")

    deliveries = [(content, images or [])]
    # 只有「卡密」(code) 类型才走多张；fixed / text / image / rich 都是固定内容，退化为 1。
    first_type = (first_card.get("type") or "code").lower() if first_card else "fixed"
    multi_ok = qty > 1 and first_type == "code"
    if multi_ok:
        for _i in range(1, qty):
            more_card, more_content, more_images, _more_err = _take_content(
                c, product, owner_id, order_no)
            if not more_content and not more_images:
                # 库存不足：把已取到的发出去，剩余张数记日志，不当作整单失败
                log(c, "delivery",
                    f"订单 {order_no} 多数量发货：仅取到 {len(deliveries)}/{qty} 张卡密（库存不足），按实际张数发货",
                    level="warn", owner_id=owner_id)
                break
            deliveries.append((more_content, more_images or []))
        # 合并落库：文字用分隔标记拼接（补发时可拆回多条），图片合并
        content = DELIVERY_SEP.join(d for d, _ in deliveries if d)
        images = [u for _, ims in deliveries for u in ims]
    if multi_ok:
        log(c, "delivery",
            f"订单 {order_no} 多数量发货：拍下 {qty} 件，实际取 {len(deliveries)} 张卡密，逐条走真实会话发送",
            owner_id=owner_id)

    # 发货方式只有一个开关：商品的 auto_confirm（点平台已发货 / 只发内容不点）。
    # 已废弃旧的 only_card 三级取或（商品/卡券/账号），避免「开关关着订单却没点发货」的错觉。
    # 兼容迁移：如果商品仍残留 only_card=1 而 auto_confirm 没显式关，按旧意图视为不点发货。
    pv = product.get("auto_confirm")
    if pv is None or str(pv) == "":
        legacy_only = int(product.get("only_card") or 0)
        want_confirm = not bool(legacy_only)
    else:
        want_confirm = bool(int(pv or 0))
    # 真实闲鱼订单才有点平台发货一说；本地单/模拟单没有平台环节。
    need_confirm = bool(account_id) and want_confirm

    if need_confirm:
        ship_mode = "auto"          # 发内容 + 自动点平台「已发货」
    elif account_id:
        ship_mode = "card_only"     # 只发内容，不点平台发货（订单保持待发货）
    else:
        ship_mode = "auto"          # 无平台环节的本地单，直接算发货完成

    # 订单状态：先记 card_sent（已发内容·待标记发货），shipped_at 留空。
    # 状态何时变 shipped，交由上层链路在「消息确实送达 / 平台确认成功」后决定：
    # - 点平台发货(need_confirm)：_do_auto_ship_locked 平台确认成功后改 shipped；
    # - 仅发卡券(不点平台)：_do_auto_ship_locked / manual_ship 在消息送达后改 shipped。
    # 无账号的模拟单/手动单没有发送环节，直接本地闭环 shipped。
    if account_id:
        status = "card_sent"
    else:
        status = "shipped"
    card_id = int(first_card["id"]) if first_card else 0
    images_json = json.dumps(images or [], ensure_ascii=False)
    if exist:
        c.execute("""UPDATE orders SET status=?,delivery_content=?,delivery_images=?,card_id=?,item_id=?,
                     account_id=?,trade_id=?,buyer_id=?,ship_mode=?,delivery_fail='',shipped_at=?,quantity=? WHERE id=?""",
                  (status, content, images_json, card_id, item_id or exist["item_id"], account_id,
                   trade_id or exist["trade_id"], buyer_id or exist["buyer_id"],
                   ship_mode, now() if status == "shipped" else "", qty, exist["id"]))
    else:
        c.execute("""INSERT INTO orders(order_no,buyer,product_id,product_name,price,status,
                     delivery_content,delivery_images,source,created_at,shipped_at,owner_id,item_id,
                     account_id,trade_id,buyer_id,ship_mode,card_id,quantity)
                     VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                  (order_no, buyer, product["id"], product["name"], product["price"], status,
                   content, images_json, source, now(), now() if status == "shipped" else "",
                   owner_id, item_id, account_id, trade_id, buyer_id, ship_mode, card_id, qty))
    brief = (content or "").replace("\n", " ")[:60] or (f"[图片 {len(images)} 张]" if images else "")
    log(c, "delivery",
        f"订单 {order_no} {'已取卡券' if account_id else '自动发货'} [{product['name']}]：{brief}"
        + ("" if need_confirm else "（只发内容，不点平台发货）"),
        owner_id=owner_id)
    # GH「无需邮寄凭证」：仅纯文字卡券(type=text)可开，开启后把卡券文字作为 tradeText
    # 随点平台发货提交，买家在闲鱼订单里看到凭证，不再发私聊。必须配合「点平台发货」，
    # 因为凭证是随 consign.dummy 接口提交的；「仅发卡券·保持待发货」模式用不上凭证。
    use_form = bool(need_confirm and first_card
                    and (first_card.get("type") or "code") == "text"
                    and int(first_card.get("use_no_logistics_form") or 0))
    form_trade_text = (content or "").strip() if use_form else ""
    if use_form:
        log(c, "delivery", f"订单 {order_no} 走「无需邮寄凭证」：卡券文字随平台发货提交，不发私聊", owner_id=owner_id)

    # want_confirm=发货方式：True 点平台已发货，False 只发内容不点。
    # 评价只在真正点过平台发货的订单上做，所以传 want_confirm 而非 need_confirm
    # （need_confirm 还要求有真实账号，本地单也传 want_confirm 以便本地评价）。
    return True, content, "卡券已取出", {"ship_mode": ship_mode, "need_confirm": need_confirm,
                                        "want_confirm": want_confirm,
                                        "card_id": card_id, "account_id": account_id,
                                        "item_id": item_id, "trade_id": trade_id,
                                        "buyer_id": buyer_id, "images": images or [],
                                        "deliveries": deliveries, "quantity": qty,
                                        "use_form": use_form, "form_trade_text": form_trade_text,
                                        "only_card": not want_confirm}


def _form_trade_text(c, card_id, content, want_confirm):
    """GH「无需邮寄凭证」：点平台发货时随 tradeText 提交的文字。
    仅当商品是「点平台发货」(want_confirm) 且该卡券是开启了凭证的纯文字卡券时返回文字，
    否则返回空串（走 GH 默认的空 tradeText，不影响普通发货）。补确认发货时用 card_id 回查。"""
    if not want_confirm or not card_id:
        return ""
    card = c.execute("SELECT type,content,use_no_logistics_form FROM cards WHERE id=?",
                     (card_id,)).fetchone()
    if card and (card["type"] or "code") == "text" and int(card["use_no_logistics_form"] or 0):
        return (card["content"] or content or "").strip()
    return ""


def _find_order_product(c, product_id, owner_id, is_admin=False):
    """下单取商品：管理员可见即可下单；普通用户可用自己的或公共商品。

    早期演示商品 / 从闲鱼同步的商品 owner_id 可能是 NULL，
    用 `owner_id=?` 精确匹配会让管理员也无法对列表里看得到的商品下单。
    """
    if is_admin:
        return c.execute("SELECT * FROM products WHERE id=?", (product_id,)).fetchone()
    return c.execute("SELECT * FROM products WHERE id=? AND (owner_id=? OR owner_id IS NULL)",
                     (product_id, owner_id)).fetchone()


@app.post("/api/orders")
def create_order(o: OrderIn, request: Request):
    u = require_user(request)
    with LOCK, tx() as c:
        product = _find_order_product(c, o.product_id, u["id"], bool(u.get("is_admin")))
        if not product:
            raise HTTPException(404, "商品不存在")
        ok, content, msg, meta = _ship(c, o.order_no, o.buyer, dict(product), o.source, u["id"])
        return {"ok": ok, "content": content, "msg": msg, "ship_mode": meta.get("ship_mode", "")}


@app.post("/api/orders/{oid}/ship")
def manual_ship(oid: int, request: Request):
    """手动发货：取卡券 → 发给买家 →（可选）点平台发货。

    订单若已发过卡券（card_sent），只补「确认发货」，不会重复取卡。
    """
    u = require_user(request)
    ret = None
    deliver = None   # 事务结束后真正发给买家：(account_id, chat_id, buyer_id, buyer, item_id, content, images, owner_id, deliveries)
    deliveries = None
    mark_shipped_after_send = False  # 仅发卡券：消息送达后本地直接标记 shipped（不去闲鱼点发货）
    form_trade_text_from_ship = ""   # 新取卡时 _ship 带出的凭证文本
    with LOCK, tx() as c:
        order = c.execute("SELECT * FROM orders WHERE id=?", (oid,)).fetchone()
        if not order or (not u.get("is_admin") and order["owner_id"] != u["id"]):
            raise HTTPException(404, "订单不存在")
        if order["status"] == "shipped":
            return {"ok": False, "msg": "订单已发货"}
        owner_id = order["owner_id"]
        product = c.execute("SELECT * FROM products WHERE id=?", (order["product_id"],)).fetchone()
        content = order["delivery_content"]
        try:
            imgs = json.loads(order["delivery_images"] or "[]")
        except Exception:
            imgs = []
        if not content and not imgs:
            if not product:
                return {"ok": False, "msg": "商品不存在，无法取卡券"}
            try:
                oqty = max(1, int(order["quantity"] or 1))
            except Exception:
                oqty = 1
            ok, content, note, meta = _ship(
                c, order["order_no"], order["buyer"], dict(product), order["source"] or "manual",
                owner_id, account_id=order["account_id"] or 0, item_id=order["item_id"] or "",
                buyer_id=order["buyer_id"] or "", trade_id=order["trade_id"] or "",
                force=True, quantity=oqty)
            if not ok:
                return {"ok": False, "msg": note}
            imgs = meta.get("images") or []
            deliveries = meta.get("deliveries")
            form_trade_text_from_ship = meta.get("form_trade_text") or ""
        # 是否代点平台发货：严格尊重商品「发货方式」。仅发卡券(auto_confirm=0)时绝不点平台。
        # 与自动发货链路 _ship 的 need_confirm 判定保持一致，杜绝「手动发货绕开设置」。
        pv = product["auto_confirm"] if product else None
        if pv is None or str(pv) == "":
            want_confirm = not bool(int(product["only_card"] or 0)) if product else True
        else:
            want_confirm = int(pv or 0) != 0

        # 平台侧确认发货
        account_id = order["account_id"] or 0
        msg_out = "已发货"
        form_only = False   # 凭证模式：内容随平台发货提交，不再发私聊
        if account_id:
            acc = c.execute("SELECT * FROM xianyu_accounts WHERE id=?", (account_id,)).fetchone()
            # 注意括号：`acc` 为空时不能把已有的 trade_id 一起吞掉
            trade_id = order["trade_id"] or (
                _resolve_trade_id(acc, order["buyer_id"] or "", order["item_id"] or "") if acc else "")
            # GH 凭证：新取卡用 _ship 带出的文本；已发卡券补确认则按 card_id 回查
            form_trade_text = form_trade_text_from_ship or _form_trade_text(
                c, order["card_id"] or 0, content, want_confirm)
            form_only = bool(form_trade_text) and want_confirm
            if not want_confirm:
                # 仅发卡券：只把卡券发给买家，不去闲鱼点发货；消息送达后本地直接标记已发货
                c.execute("UPDATE orders SET status='card_sent', delivery_content=?, card_id=?, trade_id=?, ship_mode='card_only', delivery_fail='' WHERE id=?",
                          (content, order["card_id"] or 0, trade_id, oid))
                log(c, "delivery", f"订单 {order['order_no']} 已发卡券（仅发卡券，未点平台发货）", owner_id=owner_id)
                mark_shipped_after_send = True
                ret = {"ok": True, "msg": "已发卡券（未点平台发货）", "content": content}
            elif not trade_id:
                c.execute("UPDATE orders SET status='card_sent', delivery_content=?, card_id=?, ship_mode='card_only', delivery_fail=? WHERE id=?",
                          (content, order["card_id"] or 0, "未匹配到平台订单，请在闲鱼 APP 手动点发货", oid))
                log(c, "delivery", f"订单 {order['order_no']} 手动发卡券（未匹配平台订单，待手动发货）", owner_id=owner_id)
                ret = {"ok": True, "msg": "已发卡券；未匹配到平台订单，请在闲鱼 APP 手动点发货", "content": content}
            else:
                r = xianyu_api.confirm_ship(acc["cookie"], trade_id, trade_text=form_trade_text)
                _save_refreshed_cookie(account_id, acc["cookie"], r.get("cookie_str"))
                if r.get("ok"):
                    c.execute("UPDATE orders SET status='shipped',delivery_content=?,card_id=?,trade_id=?,ship_mode='manual',shipped_at=?,delivery_fail='' WHERE id=?",
                              (content, order["card_id"] or 0, trade_id, now(), oid))
                    log(c, "delivery", f"订单 {order['order_no']} 手动发货并确认平台发货：{content[:40]}", owner_id=owner_id)
                    ret = {"ok": True, "msg": "已发货并确认平台发货", "content": content}
                    if r.get("already"):
                        ret["msg"] = "平台显示此前已发货，本地已同步（未重复点发货）"
                else:
                    c.execute("UPDATE orders SET status='card_sent',delivery_content=?,card_id=?,trade_id=?,ship_mode='card_only',delivery_fail=? WHERE id=?",
                              (content, order["card_id"] or 0, trade_id, f"平台确认发货失败：{r.get('error','')}"[:200], oid))
                    log(c, "delivery", f"订单 {order['order_no']} 平台确认发货失败，请手动点发货：{r.get('error','')}", level="warn", owner_id=owner_id)
                    ret = {"ok": True, "msg": f"已发卡券；平台确认失败（{r.get('error','')}），请在闲鱼 APP 手动点发货", "content": content}
            # 有平台账号，卡券已就绪：事务外把内容真正发给买家（私聊 chat_id == buyer_id）
            # 凭证模式(form_only)下内容随平台发货凭证提交，不再发私聊
            deliver = None if form_only else (
                account_id, order["buyer_id"] or "", order["buyer_id"] or "",
                order["buyer"] or "", order["item_id"] or "", content, imgs, owner_id,
                deliveries)
        else:
            c.execute("UPDATE orders SET status='shipped',delivery_content=?,shipped_at=? WHERE id=?", (content, now(), oid))
            log(c, "delivery", f"订单 {order['order_no']} 手动发货：{content[:40]}", owner_id=owner_id)
            ret = {"ok": True, "msg": msg_out, "content": content}
    # 事务外发消息（与自动发货链路一致，避免在事务内开新连接写 messages 造成锁竞争）
    if deliver:
        aid, chat, bid, buyer, iid, dcontent, dimgs, downer, ddels = deliver
        sent_ok, err = _deliver_to_buyer(
            aid, chat, bid, buyer, iid, dcontent, dimgs, downer,
            prefix="已发货，请查收：", reply_type="manual", deliveries=ddels)
        if sent_ok:
            ret["sent"] = True
            if mark_shipped_after_send:
                # 仅发卡券：卡券确实送达买家，本地直接标记已发货（不去闲鱼点发货）
                with tx() as c:
                    c.execute("UPDATE orders SET status='shipped', shipped_at=?, delivery_fail='' WHERE id=?",
                              (now(), oid))
                ret["msg"] = "已发货（仅发卡券，未点平台发货）"
        else:
            with tx() as c:
                c.execute("UPDATE orders SET delivery_fail=? WHERE id=?",
                          (f"卡券消息发送失败：{err}"[:200], oid))
                log(c, "delivery", f"订单 {oid} 卡券消息发送失败：{err}（请在订单管理点「补发」）",
                    level="warn", owner_id=downer)
            ret["msg"] += f"；发消息失败：{err}"
    elif mark_shipped_after_send:
        with tx() as c:
            c.execute("UPDATE orders SET status='shipped', shipped_at=?, delivery_fail='' WHERE id=?",
                      (now(), oid))
    return ret


@app.post("/api/orders/{oid}/confirm")
def confirm_order(oid: int, request: Request):
    """只发卡券模式下，卖家手动点「确认发货」：只同步本地状态，绝不代点平台发货。"""
    u = require_user(request)
    with tx() as c:
        order = c.execute("SELECT * FROM orders WHERE id=?", (oid,)).fetchone()
        if not order or (not u.get("is_admin") and order["owner_id"] != u["id"]):
            raise HTTPException(404, "订单不存在")
        if order["status"] == "shipped":
            return {"ok": False, "msg": "订单已发货"}
        # 尊重商品「发货方式」：仅发卡券(auto_confirm=0)时只同步本地状态，不点平台
        product = c.execute("SELECT auto_confirm,only_card FROM products WHERE id=?", (order["product_id"],)).fetchone()
        want_confirm = True
        if product:
            pv = product["auto_confirm"]
            if pv is None or str(pv) == "":
                want_confirm = not bool(int(product["only_card"] or 0))
            else:
                want_confirm = int(pv or 0) != 0
        if not want_confirm:
            c.execute("UPDATE orders SET status='shipped', shipped_at=?, ship_mode='card_only', delivery_fail='' WHERE id=?", (now(), oid))
            log(c, "delivery", f"订单 {order['order_no']} 卖家确认已在闲鱼 APP 发货，本地同步为已发货（系统未点平台发货）", owner_id=order["owner_id"])
            return {"ok": True, "msg": "已同步为已发货（系统未点平台发货，请确认你已在闲鱼 APP 点过发货）"}
        account_id = order["account_id"] or 0
        acc = c.execute("SELECT * FROM xianyu_accounts WHERE id=?", (account_id,)).fetchone() if account_id else None
        if not acc:
            c.execute("UPDATE orders SET status='shipped', shipped_at=?, ship_mode='manual' WHERE id=?", (now(), oid))
            return {"ok": True, "msg": "已标记为已发货"}
        trade_id = order["trade_id"] or _resolve_trade_id(
            acc, order["buyer_id"] or "", order["item_id"] or "")
        if not trade_id:
            return {"ok": False, "msg": "未匹配到平台订单，请到闲鱼 APP 手动点发货"}
        # GH 凭证：随确认发货把开启凭证的纯文字卡券内容提交到 tradeText
        form_trade_text = _form_trade_text(c, order["card_id"] or 0,
                                           order["delivery_content"] or "", want_confirm)
        r = xianyu_api.confirm_ship(acc["cookie"], trade_id, trade_text=form_trade_text)
        _save_refreshed_cookie(account_id, acc["cookie"], r.get("cookie_str"))
        if r.get("ok"):
            c.execute("UPDATE orders SET status='shipped', trade_id=?, ship_mode='manual', shipped_at=?, delivery_fail='' WHERE id=?",
                      (trade_id, now(), oid))
            log(c, "delivery", f"订单 {order['order_no']} 已确认发货", owner_id=order["owner_id"])
            if r.get("already"):
                return {"ok": True, "msg": "平台显示此前已发货，本地已同步为已发货"}
            return {"ok": True, "msg": "已确认发货"}
        return {"ok": False, "msg": f"确认发货失败：{r.get('error','')}"}


@app.post("/api/orders/{oid}/platform-ship")
def platform_ship_order(oid: int, request: Request):
    """卖家手动点「改变订单状态」：真正调用闲鱼 confirm_ship，把平台待发货订单点成发货。

    与 confirm_order 的区别：confirm_order 尊重商品「发货方式」（仅发卡券时不点平台）；
    本接口专门用于在卖家需要时，主动去闲鱼平台把这笔订单改成已发货。带 already 幂等。
    """
    u = require_user(request)
    with tx() as c:
        order = c.execute("SELECT * FROM orders WHERE id=?", (oid,)).fetchone()
        if not order or (not u.get("is_admin") and order["owner_id"] != u["id"]):
            raise HTTPException(404, "订单不存在")
        account_id = order["account_id"] or 0
        acc = c.execute("SELECT * FROM xianyu_accounts WHERE id=?", (account_id,)).fetchone() if account_id else None
        if not acc:
            return {"ok": False, "msg": "该订单没有关联闲鱼账号，无法去平台点发货"}
        trade_id = order["trade_id"] or _resolve_trade_id(
            acc, order["buyer_id"] or "", order["item_id"] or "")
        if not trade_id:
            return {"ok": False, "msg": "未匹配到平台订单号，请先点「同步闲鱼订单」再试"}
        # 点平台发货时把开启了「无需邮寄凭证」的纯文字卡券内容随 tradeText 提交（对齐 GH）
        form_trade_text = _form_trade_text(c, order["card_id"] or 0,
                                           order["delivery_content"] or "", True)
        r = xianyu_api.confirm_ship(acc["cookie"], trade_id, trade_text=form_trade_text)
        _save_refreshed_cookie(account_id, acc["cookie"], r.get("cookie_str"))
        if r.get("ok"):
            c.execute("UPDATE orders SET status='shipped', trade_id=?, ship_mode='platform', shipped_at=?, delivery_fail='' WHERE id=?",
                      (trade_id, now(), oid))
            log(c, "delivery", f"订单 {order['order_no']} 卖家手动点「改变订单状态」，已在闲鱼平台确认发货",
                owner_id=order["owner_id"])
            if r.get("already"):
                return {"ok": True, "msg": "闲鱼平台此前已发货，本地已同步为已发货"}
            return {"ok": True, "msg": "已在闲鱼平台点发货，订单状态已改变"}
        return {"ok": False, "msg": f"平台点发货失败：{r.get('error','')}"}


@app.post("/api/orders/{oid}/resend")
def resend_order(oid: int, request: Request):
    """把已取出但没发成功的卡券内容重新发给买家。

    设计取舍：发送失败时**不自动退回卡密**。内容已经和这张订单绑定，
    退回库存会让别的订单取走同一张卡密，造成「内容发给 A、卡密被 B 用」
    的串单。这里保留内容与卡密归属，只提供显式的「补发」入口：
    不重复取卡、不重复点平台发货，只把已保存的内容重新发一次。
    """
    u = require_user(request)
    with tx() as c:
        order = c.execute("SELECT * FROM orders WHERE id=?", (oid,)).fetchone()
        if not order or (not u.get("is_admin") and order["owner_id"] != u["id"]):
            raise HTTPException(404, "订单不存在")
        content = (order["delivery_content"] or "").strip()
        try:
            imgs = json.loads(order["delivery_images"] or "[]")
        except Exception:
            imgs = []
        if not content and not imgs:
            raise HTTPException(400, "订单没有可补发的内容，请先用「手动发货」取卡券")
        aid = order["account_id"] or 0
        if not aid:
            return {"ok": False, "msg": "该订单没有关联闲鱼账号，请手动复制内容发给买家"}
        acc = c.execute("SELECT * FROM xianyu_accounts WHERE id=?", (aid,)).fetchone()
        sess = c.execute("""SELECT session_id FROM messages
                            WHERE sender_id=? AND account_id=? AND session_id!=''
                            ORDER BY id DESC LIMIT 1""",
                         (order["buyer_id"] or "", aid)).fetchone()
    if not acc or not (acc["cookie"] or "").strip():
        return {"ok": False, "msg": "账号 Cookie 为空，请先重新扫码登录"}
    # 私聊场景下闲鱼的 chat_id 就是买家 user_id（去掉 @goofish 后缀）。
    # 同步进来的订单没有历史消息，messages 表查不到会话，直接用 buyer_id 兜底，
    # 否则补发永远失败——这正是"订单发了货但买家没收到内容"的根因之一。
    chat_id = (sess["session_id"] if sess else "") or (order["buyer_id"] or "")
    if not chat_id:
        return {"ok": False, "msg": "没找到与该买家的会话，请在闲鱼 APP 里手动发送"}
    ok, err = _deliver_to_buyer(
        aid, chat_id, order["buyer_id"] or "", order["buyer"] or "",
        order["item_id"] or "", content, imgs, order["owner_id"],
        prefix="补发内容，请查收：", reply_type="resend")
    with tx() as c:
        if ok:
            c.execute("UPDATE orders SET delivery_fail='' WHERE id=?", (oid,))
            log(c, "delivery", f"订单 {order['order_no']} 补发卡券内容成功",
                owner_id=order["owner_id"])
        else:
            log(c, "delivery", f"订单 {order['order_no']} 补发失败：{err}"[:160],
                level="warn", owner_id=order["owner_id"])
    return {"ok": ok, "msg": "已补发给买家" if ok else f"补发失败：{err}"}


@app.post("/api/orders/sync")
def sync_orders(d: dict, request: Request):
    """从闲鱼同步我卖出的订单（补齐平台订单号，评价与确认发货才有依据）"""
    u = require_user(request)
    aid = int((d or {}).get("account_id") or 0)
    pages = max(1, min(int((d or {}).get("pages") or 3), 10))
    with tx() as c:
        acc = c.execute("SELECT * FROM xianyu_accounts WHERE id=?", (aid,)).fetchone()
        if not acc or (not u.get("is_admin") and acc["owner_id"] != u["id"]):
            raise HTTPException(404, "账号不存在")
    added, updated, err = 0, 0, ""
    synced_cookie = acc["cookie"]
    for page in range(1, pages + 1):
        r = xianyu_api.fetch_sold_orders(synced_cookie, page=page, page_size=20, query_code="ALL")
        # 接口重签令牌后下发的新 Cookie 要一路带下去，并最后回写库
        if r.get("cookie_str") and r["cookie_str"] != synced_cookie:
            synced_cookie = r["cookie_str"]
        if not r.get("ok"):
            err = r.get("error") or "拉取失败"
            if page == 1:
                _save_refreshed_cookie(aid, acc["cookie"], synced_cookie)
                return {"ok": False, "msg": err, "raw_error": r.get("raw_error", ""),
                        "added": 0, "updated": 0}
            break
        for it in r.get("items") or []:
            order_no = it.get("order_no")
            if not order_no:
                continue
            st = str(it.get("status") or "")
            # 对照 GH 状态映射：退款/关闭单绝不能记成 pending，否则兜底任务/人工会误发货
            if any(k in st for k in ("退款成功", "已退款", "退款关闭", "交易关闭", "已关闭", "REFUND", "CLOSED")):
                local_status = "cancelled"
            elif any(k in st for k in ("退款中", "退款", "REFUNDING")):
                local_status = "refunding"
            elif any(k in st for k in ("已发货", "交易成功", "已完成", "SHIP", "SUCCESS", "COMPLETED")):
                local_status = "shipped"
            else:
                local_status = "pending"
            with tx() as c:
                exist = c.execute("SELECT * FROM orders WHERE order_no=?", (order_no,)).fetchone()
                # 平台没给 item_id 时不要拿空字符串去匹配：那会误关联到手动建的商品
                iid = it.get("item_id") or ""
                product = None
                if iid:
                    product = c.execute(
                        """SELECT * FROM products WHERE item_id=?
                           AND (owner_id=? OR owner_id IS NULL) ORDER BY id LIMIT 1""",
                        (iid, acc["owner_id"])).fetchone()
                if exist:
                    # 平台已发货（含卖家在闲鱼 APP 手动点了发货）必须能覆盖本地 card_sent，
                    # 否则只发卡券的订单会永远停在「待发货」。平台仍待发货时则保留本地状态。
                    # 平台权威状态：退款/关闭必须覆盖本地（防误判为待发货再发货）；
                    # 平台已发货覆盖本地 card_sent；平台仍待发货则保留本地进度。
                    if local_status in ("cancelled", "refunding"):
                        new_status = local_status
                    elif local_status == "shipped":
                        new_status = "shipped"
                    else:
                        new_status = (exist["status"] if exist["status"] in ("shipped", "card_sent")
                                      else local_status)
                    c.execute("""UPDATE orders SET trade_id=?, item_id=?, buyer_id=?, account_id=?, status=?,
                                 quantity=?,
                                 shipped_at=CASE WHEN ?='shipped' AND (shipped_at IS NULL OR shipped_at='')
                                                 THEN ? ELSE shipped_at END
                                 WHERE id=?""",
                              (it.get("trade_id"), it.get("item_id"), it.get("buyer_id"),
                               aid, new_status, max(1, int(it.get("quantity") or 1)),
                               new_status, now(), exist["id"]))
                    updated += 1
                else:
                    c.execute("""INSERT INTO orders(order_no,buyer,product_id,product_name,price,status,
                                 source,created_at,shipped_at,owner_id,item_id,account_id,trade_id,buyer_id,ship_mode,quantity)
                                 VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,'',?)""",
                              (order_no, it.get("buyer_nick") or it.get("buyer_id") or "闲鱼买家",
                               product["id"] if product else 0,
                               product["name"] if product else (it.get("title") or "闲鱼订单"),
                               float(it.get("price") or 0) if str(it.get("price") or "").replace(".", "", 1).isdigit() else 0,
                               local_status, "xianyu", now(), now() if local_status == "shipped" else "",
                               acc["owner_id"], it.get("item_id"), aid, it.get("trade_id"), it.get("buyer_id"),
                               max(1, int(it.get("quantity") or 1))))
                    added += 1
        if not r.get("has_more"):
            break
    _save_refreshed_cookie(aid, acc["cookie"], synced_cookie)
    suffix = f"，第 {page} 页后中断：{err}" if err else ""
    with tx() as c:
        log(c, "order", f"同步闲鱼订单：新增 {added}，更新 {updated}{suffix}",
            level="warn" if err else "info", owner_id=acc["owner_id"])
    return {"ok": True, "msg": f"同步完成：新增 {added}，更新 {updated}{suffix}",
            "added": added, "updated": updated}


# ---------- 评价文案库：一行一条，发货后随机抽一条 ----------
def _save_rate_texts(u, lines):
    """把拆好的文案入库，自动跳过完全重复的。"""
    added = skip = 0
    with tx() as c:
        for s in lines:
            if c.execute("SELECT 1 FROM rate_texts WHERE owner_id=? AND content=?",
                         (u["id"], s)).fetchone():
                skip += 1
                continue
            c.execute("""INSERT INTO rate_texts(content,enabled,used_count,created_at,owner_id)
                         VALUES(?,1,0,?,?)""", (s, now(), u["id"]))
            added += 1
        if added:
            log(c, "rate", f"评价文案库新增 {added} 条", owner_id=u["id"])
        total = c.execute("SELECT COUNT(*) FROM rate_texts WHERE owner_id=?",
                          (u["id"],)).fetchone()[0]
    return {"ok": True, "added": added, "skipped": skip, "total": total}


@app.get("/api/rate_texts")
def list_rate_texts(request: Request):
    """评价文案列表：管理员看全部，普通用户只看自己的。"""
    u = require_user(request)
    owner = owner_of(u)
    ow, oa = (" AND owner_id=?", (owner,)) if owner is not None else ("", ())
    with tx() as c:
        items = rows(c, f"SELECT * FROM rate_texts WHERE 1=1{ow} ORDER BY id DESC", oa)
    return {"items": items, "total": len(items),
            "enabled": sum(1 for x in items if int(x["enabled"] or 0))}


@app.post("/api/rate_texts")
def add_rate_texts(d: dict, request: Request):
    """粘贴添加：自动按行/句拆成一条条，一行一条。"""
    u = require_user(request)
    lines = _split_rate_lines((d or {}).get("text") or "")
    if not lines:
        raise HTTPException(400, "没有识别到可用的评价文案")
    return _save_rate_texts(u, lines)


@app.post("/api/rate_texts/upload")
async def upload_rate_texts(request: Request, file: UploadFile = File(...)):
    """上传 txt/csv/md：按行读取，一行一条，自动去重。"""
    u = require_user(request)
    raw = await file.read()
    if not raw:
        raise HTTPException(400, "文件为空")
    if len(raw) > 2 * 1024 * 1024:
        raise HTTPException(400, "文件不能超过 2MB")
    text = None
    for enc in ("utf-8-sig", "gb18030", "utf-16"):
        try:
            text = raw.decode(enc)
            break
        except Exception:
            continue
    if text is None:
        raise HTTPException(400, "无法识别文件编码，请另存为 UTF-8 编码的 txt")
    lines = _split_rate_lines(text)
    if not lines:
        raise HTTPException(400, "文件里没有可用的文案，请确认一行一条")
    return _save_rate_texts(u, lines)


@app.get("/api/rate_texts/random")
def random_rate_text(request: Request):
    """随机预览一条（不计数、不发送）。"""
    u = require_user(request)
    owner = owner_of(u)
    ow, oa = (" AND owner_id=?", (owner,)) if owner is not None else ("", ())
    with tx() as c:
        r = c.execute(f"SELECT * FROM rate_texts WHERE enabled=1{ow} ORDER BY RANDOM() LIMIT 1",
                      oa).fetchone()
    return {"content": (r["content"] if r else "")}


@app.patch("/api/rate_texts/{tid}")
def toggle_rate_text(tid: int, d: dict, request: Request):
    u = require_user(request)
    with tx() as c:
        if not can_touch(c, "rate_texts", tid, u):
            raise HTTPException(404, "文案不存在")
        c.execute("UPDATE rate_texts SET enabled=? WHERE id=?",
                  (1 if (d or {}).get("enabled") else 0, tid))
    return {"ok": True}


@app.post("/api/rate_texts/toggle_all")
def toggle_all_rate_texts(d: dict, request: Request):
    u = require_user(request)
    on = 1 if (d or {}).get("enabled") else 0
    with tx() as c:
        c.execute("UPDATE rate_texts SET enabled=? WHERE owner_id=?", (on, u["id"]))
    return {"ok": True}


@app.delete("/api/rate_texts/{tid}")
def del_rate_text(tid: int, request: Request):
    u = require_user(request)
    with tx() as c:
        if not can_touch(c, "rate_texts", tid, u):
            raise HTTPException(404, "文案不存在")
        c.execute("DELETE FROM rate_texts WHERE id=?", (tid,))
    return {"ok": True}


@app.delete("/api/rate_texts")
def clear_rate_texts(request: Request):
    u = require_user(request)
    with tx() as c:
        c.execute("DELETE FROM rate_texts WHERE owner_id=?", (u["id"],))
        log(c, "rate", "清空评价文案库", owner_id=u["id"])
    return {"ok": True}


@app.get("/api/rate/pending")
def rate_pending(request: Request, account_id: int):
    """查看平台「待评价」订单"""
    u = require_user(request)
    with tx() as c:
        acc = c.execute("SELECT * FROM xianyu_accounts WHERE id=?", (account_id,)).fetchone()
        if not acc or (not u.get("is_admin") and acc["owner_id"] != u["id"]):
            raise HTTPException(404, "账号不存在")
    r = xianyu_api.fetch_pending_rates(acc["cookie"])
    _save_refreshed_cookie(account_id, acc["cookie"], r.get("cookie_str"))
    # 内部函数带 cookie_str 是为了回写库，绝不能把完整 Cookie 下发给浏览器
    r.pop("cookie_str", None)
    return r


@app.post("/api/rate/run")
def rate_run(d: dict, request: Request):
    """立即评价：后台线程逐条评价，接口立刻返回，避免长时间占用连接"""
    u = require_user(request)
    aid = int((d or {}).get("account_id") or 0)
    limit = max(1, min(int((d or {}).get("limit") or 5), 20))
    force = bool((d or {}).get("force"))
    with tx() as c:
        acc = c.execute("SELECT * FROM xianyu_accounts WHERE id=?", (aid,)).fetchone()
        if not acc or (not u.get("is_admin") and acc["owner_id"] != u["id"]):
            raise HTTPException(404, "账号不存在")
        if not force and not int(acc["auto_rate"] or 0):
            raise HTTPException(400, "请先在账号设置里开启自动评价")
    t = threading.Thread(target=_rate_batch, args=(aid, limit), daemon=True)
    t.start()
    return {"ok": True, "msg": f"已开始评价，最多 {limit} 条，间隔 20~45 秒"}


def _rate_batch(account_id, limit):
    """从平台待评价列表取前 N 条逐条好评（拟人间隔）"""
    with tx() as c:
        acc = c.execute("SELECT * FROM xianyu_accounts WHERE id=?", (account_id,)).fetchone()
    if not acc:
        return
    r = xianyu_api.fetch_pending_rates(acc["cookie"])
    cookie = r.get("cookie_str") or acc["cookie"]
    _save_refreshed_cookie(account_id, acc["cookie"], r.get("cookie_str"))
    if not r.get("ok"):
        with tx() as c:
            log(c, "rate", f"拉取待评价列表失败：{r.get('error','')}"[:160], level="warn",
                owner_id=acc["owner_id"])
        return
    items = (r.get("items") or [])[:limit]
    if not items:
        with tx() as c:
            log(c, "rate", "没有待评价订单", owner_id=acc["owner_id"])
        return
    ok_n = 0
    for i, it in enumerate(items):
        if i:
            time.sleep(random.randint(20, 45))
        # 每条都从文案库里随机抽，避免同一句话重复刷
        feedback = _pick_rate_text(acc["owner_id"] if "owner_id" in acc.keys() else None,
                                   acc["rate_content"])
        res = xianyu_api.rate_buyer(cookie, it["trade_id"], feedback)
        if res.get("cookie_str") and res["cookie_str"] != cookie:
            _save_refreshed_cookie(account_id, cookie, res["cookie_str"])
            cookie = res["cookie_str"]
        with tx() as c:
            if res.get("ok"):
                ok_n += 1
                c.execute("UPDATE orders SET is_rated=1 WHERE trade_id=?", (it["trade_id"],))
                log(c, "rate", f"已评价买家 {it.get('buyer_nick') or it['trade_id']}",
                    owner_id=acc["owner_id"])
            else:
                log(c, "rate", f"评价失败 {it['trade_id']}：{res.get('error','')}"[:160],
                    level="warn", owner_id=acc["owner_id"])
    with tx() as c:
        log(c, "rate", f"本轮评价完成：成功 {ok_n}/{len(items)}", owner_id=acc["owner_id"])


def _rate_loop():
    """后台自动评价：每 15 分钟扫一次开启自动评价的在线账号。

    限速策略（避免被判机器人）：每次最多 3 条、间隔 20~45 秒、只在 8:00-23:00 执行。
    """
    while True:
        try:
            time.sleep(900)
            hour = datetime.now().hour
            if hour < 8 or hour >= 23:
                continue
            with tx() as c:
                accs = c.execute("SELECT * FROM xianyu_accounts WHERE auto_rate=1 AND cookie!=''").fetchall()
            for acc in accs:
                _rate_batch(acc["id"], 3)
        except Exception as e:
            print(f"[rate loop] {e}")


@app.delete("/api/orders/{oid}")
def del_order(oid: int, request: Request):
    u = require_user(request)
    with tx() as c:
        if not can_touch(c, "orders", oid, u):
            raise HTTPException(403, "无权操作此订单")
        c.execute("DELETE FROM orders WHERE id=?", (oid,))
        return {"ok": True}


# ================= 消息 & 自动回复（核心） =================
@app.get("/api/messages")
def get_messages(request: Request, session_id: Optional[str] = None, limit: int = 100):
    u = require_user(request)
    where, args = "1=1", []
    if session_id:
        where += " AND session_id=?"; args.append(session_id)
    with tx() as c:
        owner = owner_of(u)
        ow = (" AND owner_id=?") if owner is not None else ""
        return rows(c, f"SELECT * FROM messages WHERE {where}{ow} ORDER BY id DESC LIMIT ?",
                    tuple(args) + ((owner,) if owner is not None else ()) + (limit,))


@app.get("/api/sessions")
def get_sessions(request: Request):
    u = require_user(request)
    owner = owner_of(u)
    ow = (" WHERE owner_id=?") if owner is not None else ""
    oa = (owner,) if owner is not None else ()
    with tx() as c:
        return rows(c, f"""SELECT session_id, buyer, MAX(created_at) last_at, COUNT(*) cnt
                          FROM messages{ow} GROUP BY session_id ORDER BY last_at DESC LIMIT 30""", oa)


def _auto_reply(c, buyer, content, session_id, owner_id):
    """自动回复核心：关键词优先（按 priority），命中即回；否则默认回复。"""
    sid = session_id or f"s{buyer}"
    c.execute("INSERT INTO messages(session_id,buyer,direction,content,created_at,owner_id) VALUES(?,?,'in',?,?,?)",
              (sid, buyer, content, now(), owner_id))
    ar = c.execute("SELECT value FROM settings WHERE key='auto_reply' AND owner_id=?", (owner_id,)).fetchone()
    if ar and ar[0] == "off":
        log(c, "reply", "自动回复已关闭，消息仅记录", owner_id=owner_id)
        return {"replied": False, "reply": "", "type": "off"}
    hit = None
    for kw in rows(c, "SELECT * FROM keywords WHERE status='on' AND owner_id=? ORDER BY priority DESC, id ASC", (owner_id,)):
        k = kw["keyword"]
        matched = (content.strip() == k) if kw["match_type"] == "exact" else (k in content)
        if matched:
            hit = kw
            break
    if hit:
        reply, rtype = hit["reply"], "keyword"
    else:
        dr = c.execute("SELECT value FROM settings WHERE key='default_reply' AND owner_id=?", (owner_id,)).fetchone()
        reply, rtype = (dr[0] if dr else "您好，稍等一下哦～"), "default"
    c.execute("INSERT INTO messages(session_id,buyer,direction,content,reply_type,created_at,owner_id) VALUES(?,?,'out',?,?,?,?)",
              (sid, buyer, reply, rtype, now(), owner_id))
    log(c, "reply", f"[{buyer}] {content[:20]} → 自动回复({rtype})：{reply[:30]}", owner_id=owner_id)
    return {"replied": True, "reply": reply, "type": rtype}


@app.post("/api/messages")
def send_message(m: MessageIn, request: Request):
    u = require_user(request)
    with tx() as c:
        return _auto_reply(c, m.buyer, m.content, m.session_id, u["id"])


def _inbox_owner(body):
    """外部 webhook 未带登录态：按 body.owner_id 指定，缺省归首个管理员。"""
    oid = body.get("owner_id") if isinstance(body, dict) else None
    if oid:
        return int(oid)
    with tx() as c:
        r = c.execute("SELECT id FROM users WHERE is_admin=1 ORDER BY id LIMIT 1").fetchone()
        return r[0] if r else 1


def _check_inbox_auth(request: Request):
    """/api/inbox/* 是免登录的外部对接口，公网裸奔等于把发货/回复能力开放给任何人。
    必须配置环境变量 INBOX_TOKEN，调用方带 X-Inbox-Token 头；未配置则一律拒绝。"""
    token = os.environ.get("INBOX_TOKEN", "").strip()
    if not token:
        raise HTTPException(403, "inbox 接口未启用（需配置环境变量 INBOX_TOKEN）")
    got = (request.headers.get("X-Inbox-Token") or "").strip()
    if not got or not secrets.compare_digest(got, token):
        raise HTTPException(401, "inbox 令牌无效")


# 供外部真实客户端/webhook 推送消息进来（对接层占位）
@app.post("/api/inbox/message")
def inbox_message(m: MessageIn, request: Request):
    _check_inbox_auth(request)
    # 兼容 MessageIn 之外的 owner_id 字段
    body = m.model_dump()
    oid = _inbox_owner(body)
    with tx() as c:
        return _auto_reply(c, m.buyer, m.content, m.session_id, oid)


# 供外部推送订单进来（对接层占位）
@app.post("/api/inbox/order")
def inbox_order(o: OrderIn, request: Request):
    _check_inbox_auth(request)
    body = o.model_dump()
    oid = _inbox_owner(body)
    with LOCK, tx() as c:
        product = _find_order_product(c, o.product_id, oid)
        if not product:
            raise HTTPException(404, "商品不存在")
        ok, content, msg, meta = _ship(c, o.order_no, o.buyer, dict(product), o.source, oid)
        return {"ok": ok, "content": content, "msg": msg}


# ================= 日志 & 设置 =================
@app.get("/api/logs")
def get_logs(request: Request, typ: Optional[str] = None, limit: int = 200):
    u = require_user(request)
    where, args = "1=1", []
    if typ:
        where += " AND type=?"; args.append(typ)
    with tx() as c:
        owner = owner_of(u)
        ow = (" AND owner_id=?") if owner is not None else ""
        return rows(c, f"SELECT * FROM logs WHERE {where}{ow} ORDER BY id DESC LIMIT ?",
                    tuple(args) + ((owner,) if owner is not None else ()) + (limit,))


@app.delete("/api/logs")
def clear_logs(request: Request):
    u = require_user(request)
    with tx() as c:
        owner = owner_of(u)
        if owner is not None:
            c.execute("DELETE FROM logs WHERE owner_id=?", (owner,))
        else:
            c.execute("DELETE FROM logs")
        return {"ok": True}


@app.get("/api/settings")
def get_settings(request: Request):
    u = require_user(request)
    with tx() as c:
        result = {r["key"]: r["value"] for r in c.execute(
            "SELECT key,value FROM settings WHERE owner_id=?", (u["id"],))}
        # 补默认值
        for k, v in {"auto_reply":"on","auto_delivery":"on","default_reply":"您好，稍等一下哦～","seller_name":"小店"}.items():
            result.setdefault(k, v)
        return result


@app.post("/api/settings")
def set_settings(s: SettingsIn, request: Request):
    u = require_user(request)
    with tx() as c:
        for k, v in s.settings.items():
            exists = c.execute("SELECT 1 FROM settings WHERE key=? AND owner_id=?", (k, u["id"])).fetchone()
            if exists:
                c.execute("UPDATE settings SET value=? WHERE key=? AND owner_id=?", (str(v), k, u["id"]))
            else:
                c.execute("INSERT INTO settings(key,value,owner_id) VALUES(?,?,?)", (k, str(v), u["id"]))
        log(c, "setting", "更新系统设置", owner_id=u["id"])
        return {"ok": True}


# ================= 统一鉴权中间件 =================
@app.middleware("http")
async def auth_guard(request: Request, call_next):
    path = request.url.path
    # 公开：认证接口、首页、静态资源、健康检查、外部 webhook 推送
    if (path.startswith("/api/auth/") or path in ("/", "/healthz")
            or path.startswith("/static/") or path.startswith("/api/inbox/")):
        return await call_next(request)
    # 其余 /api/* 一律要求登录
    if path.startswith("/api/") and not current_user(request):
        return JSONResponse({"detail": "未登录或登录已过期"}, status_code=401)
    return await call_next(request)


@app.get("/healthz")
def healthz():
    return {"ok": True}


# ================= 静态页面 =================
@app.get("/")
def index():
    return FileResponse(os.path.join(STATIC, "index.html"))


app.mount("/static", StaticFiles(directory=STATIC), name="static")


def _auto_start_clients():
    """应用启动时自动恢复在线闲鱼账号的客户端（尊重环境变量开关）。

    跳过明确失效 / 风控中的账号：盲目重连只会让 RGV587 冷却时间更长，
    这类账号需要在界面点「续期」或重新扫码。
    """
    if os.environ.get("DISABLE_XIANYU_LIVE") == "1":
        return
    try:
        with tx() as c:
            accs = c.execute("""SELECT id FROM xianyu_accounts
                                WHERE status='online' AND cookie!=''
                                  AND COALESCE(token_state,'') NOT IN ('session','invalid','risk')
                                ORDER BY id""").fetchall()
        for a in accs:
            try:
                start_client(a["id"])
            except Exception as e:
                print(f"[auto start client {a['id']}] {e}")
    except Exception as e:
        print(f"[auto start clients] {e}")


def _renew_loop():
    """后台 Cookie 续期：每 20 分钟巡检，登录态正常的账号每 6 小时续一次。

    只调 hasLogin.do 滚动刷新 sgcookie 等长期 Cookie，不去取 IM token，
    避免频繁请求触发闲鱼 RGV587 风控。
    """
    time.sleep(120)
    while True:
        try:
            with tx() as c:
                accs = c.execute("""SELECT * FROM xianyu_accounts
                                    WHERE cookie!='' AND COALESCE(auto_renew,1)=1 AND status='online'
                                    ORDER BY id""").fetchall()
            for acc in accs:
                last = acc["last_renew_at"] or ""
                fresh = False
                if last:
                    try:
                        fresh = (datetime.now() - datetime.strptime(last, "%Y-%m-%d %H:%M:%S")).total_seconds() < 6 * 3600
                    except Exception:
                        fresh = False
                if fresh:
                    continue
                res = xianyu_session.renew_login(acc["cookie"])
                if not res.get("ok") or not res.get("cookie_str"):
                    # 判据收紧后不再把「假成功」的新 Cookie 覆盖掉正常登录态
                    with tx() as c:
                        log(c, "account",
                            f"账号 #{acc['id']} 后台续期未确认：{'；'.join(res.get('steps') or [])[:160]}",
                            level="warn", owner_id=acc["owner_id"])
                    continue
                with tx() as c:
                    c.execute("""UPDATE xianyu_accounts SET cookie=?, last_renew_at=?,
                                 token_state='ok', token_note=?, renew_count=COALESCE(renew_count,0)+1
                                 WHERE id=?""",
                              (res["cookie_str"], now(), "后台自动续期（三级链路）", acc["id"]))
                    log(c, "account", f"账号 #{acc['id']} 后台自动续期：{res.get('msg','')}"[:160],
                        owner_id=acc["owner_id"])
                cl = CLIENTS.get(acc["id"])
                if cl:
                    cl.cookie = res["cookie_str"]
        except Exception as e:
            print(f"[renew loop] {e}")
        time.sleep(1200)


_PENDING_SHIP_BUSY = set()   # 账号级防重入，避免多轮兜底任务并发拉同一账号
# GH 式 5 秒快速补发的冷却/防重入（订单级）：
# - _REDELIVERY_COOLDOWN: order_no -> 下次可重试 epoch 秒，失败订单短冷却，避免每 5 秒刷屏
# - _REDELIVERY_BUSY: 正在补发的订单号，防本层重复派线程
_REDELIVERY_COOLDOWN = {}
_REDELIVERY_BUSY = set()


def _pending_ship_pass():
    """一轮「待发货订单 → 自动发货」兜底。

    背景（实战验证）：闲鱼 WebSocket 付款提醒并不总能推到本机（账号显示 online，
    但 syncPush 空包、消息表 in 方向 0 条），只靠付款消息触发发货会导致已付款订单
    永远 pending、每笔都要人工兜底。GH 的做法是多路触发：除付款消息外，另起定时任务
    主动拉「待发货订单」补发。这里落地同样的兜底。

    安全边界：
    - 只处理平台真实订单（NOT_SHIP 拉来的、order_no 是平台号）；
    - 已 shipped/card_sent 的订单由 _ship 幂等跳过，不会重复发/重复扣卡；
    - 尊重全局 auto_delivery 总开关与商品 auto_ship 开关；
    - 尊重商品 auto_confirm（点发货 / 只发内容），由 _do_auto_ship 统一处理。
    """
    try:
        with tx() as c:
            # 全局总开关关闭则整轮跳过
            rows = c.execute("SELECT owner_id,value FROM settings WHERE key='auto_delivery'").fetchall()
            if any(r["value"] == "off" for r in rows):
                return
            accs = c.execute("""SELECT a.* FROM xianyu_accounts a
                                WHERE a.status IN ('online','reconnecting') OR a.live_status IN ('online','reconnecting')
                                ORDER BY a.id""").fetchall()
    except Exception as e:
        print(f"[pending ship pass] load accounts: {e}")
        return

    for acc in accs:
        aid = acc["id"]
        if aid in _PENDING_SHIP_BUSY:
            continue
        _PENDING_SHIP_BUSY.add(aid)
        try:
            cookie = acc["cookie"] or ""
            cur = cookie
            matched = 0
            for page in (1, 2):
                r = xianyu_api.fetch_sold_orders(cur, page=page, page_size=20, query_code="NOT_SHIP")
                if r.get("cookie_str"):
                    cur = r["cookie_str"]
                if not r.get("ok"):
                    break
                items = r.get("items") or []
                for it in items:
                    order_no = str(it.get("order_no") or it.get("trade_id") or "").strip()
                    if not order_no:
                        continue
                    iid = str(it.get("item_id") or "")
                    buyer_id = str(it.get("buyer_id") or "")
                    buyer = it.get("buyer_nick") or buyer_id or "闲鱼买家"
                    with tx() as c:
                        order = c.execute("SELECT * FROM orders WHERE order_no=?", (order_no,)).fetchone()
                        # 平台状态映射：退款/关闭单绝不能入库发货，避免兜底误发
                        pst = str(it.get("status") or "")
                        if any(k in pst for k in ("退款成功", "已退款", "退款关闭", "交易关闭", "已关闭", "REFUND", "CLOSED")):
                            continue
                        # 关键修复：平台「待发货」但本地库里还没有的订单（WebSocket 付款消息
                        # 没推到本机时的常态），必须先同步入库，否则会被跳过、永远漏发。
                        # 这才是 GH 式多路触发的意义——不依赖付款消息先入库。
                        if not order:
                            p = None
                            if iid:
                                p = c.execute(
                                    """SELECT * FROM products WHERE item_id=?
                                       AND (owner_id=? OR owner_id IS NULL) ORDER BY id LIMIT 1""",
                                    (iid, acc["owner_id"])).fetchone()
                            price = float(it.get("price")) if str(it.get("price") or "").replace(".", "", 1).isdigit() else 0
                            c.execute("""INSERT INTO orders
                                (order_no,buyer,product_id,product_name,price,status,source,created_at,
                                 shipped_at,owner_id,item_id,account_id,trade_id,buyer_id,ship_mode,quantity)
                                VALUES(?,?,?,?,?,'pending','xianyu',?,'',?,?,?,?,?,'',?)""",
                                (order_no, buyer, p["id"] if p else 0,
                                 p["name"] if p else (it.get("title") or "闲鱼订单"), price,
                                 it.get("created") or now(), acc["owner_id"], iid, aid,
                                 it.get("trade_id") or order_no, buyer_id,
                                 max(1, int(it.get("quantity") or 1))))
                            log(c, "delivery",
                                f"兜底同步新订单入库：{order_no}（付款消息未推送，平台显示待发货）",
                                owner_id=acc["owner_id"])
                            order = c.execute("SELECT * FROM orders WHERE order_no=?", (order_no,)).fetchone()
                        # 已发/已处理的一律跳过，靠状态保证幂等
                        if not order or order["status"] != "pending":
                            continue
                        product = None
                        if iid:
                            product = c.execute(
                                """SELECT * FROM products WHERE item_id=?
                                   AND (owner_id=? OR owner_id IS NULL) ORDER BY id LIMIT 1""",
                                (iid, acc["owner_id"])).fetchone()
                        if not product and order["product_id"]:
                            product = c.execute("SELECT * FROM products WHERE id=?", (order["product_id"],)).fetchone()
                        if not product:
                            continue
                        # sqlite3.Row 没有 .get()，用键访问（原 .get 写法必抛异常导致兜底失效）
                        auto_ship_val = product["auto_ship"] if "auto_ship" in product.keys() else 1
                        if int(auto_ship_val or 0) == 0:
                            continue
                        # 构造 _do_auto_ship 需要的 msg（从订单/平台数据还原）
                        msg = {
                            "chat_id": buyer_id or order["buyer_id"] or "",
                            "sender_id": buyer_id or order["buyer_id"] or "",
                            "nick": buyer,
                            "item_id": iid or order["item_id"] or "",
                            "order_id": order_no,
                            "quantity": max(1, int(it.get("quantity") or order["quantity"] or 1)),
                        }
                        aid_for_ship = order["account_id"] or aid
                        prod = dict(product)
                    if not msg["chat_id"] or not msg["item_id"]:
                        continue
                    matched += 1
                    with tx() as c:
                        log(c, "delivery", f"兜底触发：待发货订单 {order_no} 已付款未发货，自动补发（GH 式多路触发）",
                            owner_id=acc["owner_id"])
                    # 复用自动发货链路（含拟人延迟可省，兜底直接发）
                    threading.Thread(target=_do_auto_ship,
                                     args=(aid_for_ship, msg, prod, order_no), daemon=True).start()
                if not r.get("has_more") or len(items) < 20:
                    break
            _save_refreshed_cookie(aid, cookie, cur)
            if matched:
                with tx() as c:
                    log(c, "delivery", f"账号 #{aid} 兜底补发 {matched} 笔待发货订单",
                        owner_id=acc["owner_id"])
        except Exception as e:
            print(f"[pending ship pass] account {aid}: {e}")
        finally:
            _PENDING_SHIP_BUSY.discard(aid)


def _pending_ship_loop():
    """后台兜底：每 60 秒拉一次待发货订单补发（GH 式多路触发）。"""
    time.sleep(45)   # 启动后先缓一缓，等客户端连上
    with tx() as c:
        log(c, "delivery", "待发货兜底任务已启动（每 60 秒拉一次平台待发货订单补发，GH 式多路触发）")
    while True:
        try:
            _pending_ship_pass()
        except Exception as e:
            print(f"[pending ship loop] {e}")
        time.sleep(60)


def _quick_redelivery_pass():
    """GH 式「5 秒快速补发」一轮：扫本地已付款未发货订单，直接复用发货链路补发。

    与 _pending_ship_pass（60 秒拉平台）的分工，对齐 GH scheduler：
    - 60 秒层 = fetch_pending_orders：从平台把待发货订单同步入库（解决付款消息未推送）；
    - 5 秒层  = redelivery：扫本地 status='pending' 的闲鱼订单尽快发出，不拉平台接口，
               更快、更轻。GH 该层默认 5 秒（本代码 scheduler_order_loops.py 可查）。

    安全边界（全部复用既有链路，不新增发货逻辑）：
    - 只处理本地 status='pending' 且 source='xianyu' 的订单；
    - _do_auto_ship 内部 Redis 锁 + _ship 状态幂等，重复扫到也不会重发/重扣卡；
    - 尊重全局 auto_delivery 与商品 auto_ship 开关；
    - 订单级冷却：失败订单 60 秒内不再重试，避免每 5 秒刷屏（GH 也是冷却机制）。
    """
    now_ts = time.time()
    # 清理过期冷却
    for k in [k for k, v in list(_REDELIVERY_COOLDOWN.items()) if v <= now_ts]:
        _REDELIVERY_COOLDOWN.pop(k, None)
    try:
        with tx() as c:
            rows = c.execute("SELECT owner_id,value FROM settings WHERE key='auto_delivery'").fetchall()
            if any(r["value"] == "off" for r in rows):
                return
            # 本地已付款未发货的闲鱼订单（GH redelivery：查本地库，不拉平台）
            orders = c.execute("""SELECT * FROM orders
                                  WHERE source='xianyu' AND status='pending'
                                  ORDER BY id""").fetchall()
    except Exception as e:
        print(f"[quick redelivery] load orders: {e}")
        return

    for o in orders:
        order_no = o["order_no"]
        if order_no in _REDELIVERY_COOLDOWN or order_no in _REDELIVERY_BUSY:
            continue
        _REDELIVERY_BUSY.add(order_no)
        try:
            # 二查状态：期间可能已被付款消息/60 秒层发掉，避免重复派发
            with tx() as c:
                cur = c.execute("SELECT status FROM orders WHERE order_no=?", (order_no,)).fetchone()
                if not cur or cur["status"] != "pending":
                    continue
                product = None
                pid = o["product_id"]
                if pid:
                    product = c.execute("SELECT * FROM products WHERE id=?", (pid,)).fetchone()
                if not product:
                    # 没有关联商品无法发货，短冷却避免每轮刷屏
                    _REDELIVERY_COOLDOWN[order_no] = now_ts + 60
                    continue
                auto_ship_val = product["auto_ship"] if "auto_ship" in product.keys() else 1
                if int(auto_ship_val or 0) == 0:
                    _REDELIVERY_COOLDOWN[order_no] = now_ts + 60
                    continue
                acc_id = o["account_id"] or 0
                # 验证会话可用（buyer_id/item_id 缺失则跳过，等 60 秒层带平台数据补齐）
                if not (o["buyer_id"] or "") or not (o["item_id"] or ""):
                    continue
                msg = {
                    "chat_id": o["buyer_id"],
                    "sender_id": o["buyer_id"],
                    "nick": o["buyer"] or "闲鱼买家",
                    "item_id": o["item_id"],
                    "order_id": o["trade_id"] or order_no,
                    "quantity": max(1, int(o["quantity"] or 1)),
                }
                prod = dict(product)
            # 复用同一发货链路（Redis 锁 + 幂等），直接发不拟人延迟
            threading.Thread(target=_do_auto_ship,
                             args=(acc_id, msg, prod, order_no), daemon=True).start()
            # 派发后给一个短冷却：成功则状态变 card_sent/shipped 不再命中；
            # 失败则 60 秒内不重复派发，避免刷屏（GH 同款冷却思路）
            _REDELIVERY_COOLDOWN[order_no] = now_ts + 60
            with tx() as c:
                log(c, "delivery", f"5秒快速补发：订单 {order_no} 已付款未发货，复用发货链路补发（GH 式 redelivery）",
                    owner_id=o["owner_id"])
        except Exception as e:
            print(f"[quick redelivery] order {order_no}: {e}")
            _REDELIVERY_COOLDOWN[order_no] = now_ts + 60
        finally:
            _REDELIVERY_BUSY.discard(order_no)


def _quick_redelivery_loop():
    """GH 式 5 秒快速补发循环：对齐 GH redelivery（默认 5 秒）。"""
    time.sleep(20)   # 启动后先缓一缓，等 60 秒同步层与客户端就绪
    with tx() as c:
        log(c, "delivery", "5秒快速补发任务已启动（每 5 秒扫本地待发货订单补发，GH 式 redelivery）")
    while True:
        try:
            _quick_redelivery_pass()
        except Exception as e:
            print(f"[quick redelivery loop] {e}")
        time.sleep(5)


def _start_bg_tasks():
    """自动评价 / Cookie 续期 / 待发货兜底等后台任务（可用 DISABLE_XIANYU_LIVE=1 关闭）"""
    if os.environ.get("DISABLE_XIANYU_LIVE") == "1":
        return
    for target in (_rate_loop, _renew_loop, _pending_ship_loop, _quick_redelivery_loop):
        threading.Thread(target=target, daemon=True).start()


if __name__ == "__main__":
    init_db()
    _auto_start_clients()
    _start_bg_tasks()
    import uvicorn
    port = int(os.environ.get("PORT", "8770"))
    uvicorn.run(app, host="0.0.0.0", port=port)
else:
    init_db()
    _auto_start_clients()
    _start_bg_tasks()
