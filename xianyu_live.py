# -*- coding: utf-8 -*-
"""
服务器闲鱼客户端（学习自 zhinianboke/xianyu-auto-reply）
把闲鱼网页版 IM 跑在服务器上：mtop 取 token → 连 wss-goofish → 注册握手 →
收消息落库 / 发消息给买家。每个闲鱼账号一个后台线程，断线自动重连。

与初版相比补齐了 5 个关键点（这些是长连接能稳定存活、消息不丢的原因）：
1. 每条推送都要回 ACK，否则服务端会重推甚至断连
2. 应用层心跳 /! ，配合底层 ping 双保险，半开连接能被发现
3. syncPushPackage 同步包解析（登录瞬间的离线消息全在这里）
4. 消息去重（bizTag/extJson 里的 messageId）
5. 图片消息真实 URL 解析（reminderContent 只是 "[图片]" 占位符）
"""
import asyncio
import base64
import json
import re
import random
import threading
import time
from datetime import datetime

try:
    import websockets
    import requests
except ImportError:
    websockets = None
    requests = None

try:
    import msgpack as _msgpack
except ImportError:
    _msgpack = None

from xianyu_api import parse_cookie, generate_sign, UA, APP_KEY
import xianyu_session

WS_URL = "wss://wss-goofish.dingtalk.com/"
TOKEN_API = "mtop.taobao.idlemessage.pc.login.token"
IM_APP_KEY = "444e9908a51d1cb236a27862abc769c9"
HEARTBEAT_INTERVAL = 15          # 应用层心跳间隔（对齐 GH，半开连接更快发现）
IDLE_TIMEOUT = 40                # 多久没有任何入站数据就认为连接已死（GH 约 30s，留余量）
RECONNECT_DELAY = 8
DEDUP_TTL = 3600                 # 消息去重窗口
DEDUP_MAX = 5000


def gen_mid() -> str:
    return f"{int(1000 * random.random())}{int(time.time() * 1000)} 0"


def gen_uuid() -> str:
    return f"-{int(time.time() * 1000)}1"


def gen_device_id(user_id: str) -> str:
    chars = "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz"
    r = []
    for i in range(36):
        if i in (8, 13, 18, 23):
            r.append("-")
        elif i == 14:
            r.append("4")
        elif i == 19:
            rv = int(16 * random.random())
            r.append(chars[(rv & 0x3) | 0x8])
        else:
            r.append(chars[int(16 * random.random())])
    return "".join(r)


def fetch_im_token(cookie_str: str, device_id: str) -> tuple[str, str, str]:
    """兼容旧调用：返回 (token, new_cookie_str, error)。

    实际逻辑在 xianyu_session.fetch_im_token：令牌过期自动重签重试、
    风控/登录失效分类返回，不再因为一个畸形的 Set-Cookie 直接抛异常。
    """
    res = xianyu_session.fetch_im_token(cookie_str, device_id)
    if res.get("ok"):
        return res["token"], res.get("cookie_str") or cookie_str, ""
    return "", res.get("cookie_str") or cookie_str, f"[{res.get('kind')}] {res.get('msg')}"


# ---------------- 内容解码 ----------------

def decode_payload(raw) -> dict | None:
    """把消息内容载荷解成 dict。支持明文 JSON / base64+JSON / base64+msgpack。"""
    if isinstance(raw, dict):
        return raw
    if not isinstance(raw, (str, bytes)) or not raw:
        return None
    if isinstance(raw, str):
        s = raw.strip()
        if s.startswith("{"):
            try:
                obj = json.loads(s)
                return obj if isinstance(obj, dict) else None
            except Exception:
                pass
        try:
            blob = base64.b64decode(s + "=" * (-len(s) % 4))
        except Exception:
            return None
    else:
        blob = raw
    try:
        return json.loads(blob.decode("utf-8"))
    except Exception:
        pass
    if _msgpack is not None:
        try:
            obj = _msgpack.unpackb(blob, raw=False, strict_map_key=False)
            if isinstance(obj, dict):
                return obj
        except Exception:
            pass
    return None


def interpret_content(d: dict) -> tuple[str, list, str]:
    """内容 dict → (文本, 图片URL列表, 类型)"""
    if not isinstance(d, dict):
        return "", [], ""
    ct = d.get("contentType", 0)
    if ct == 1 and "text" in d:
        t = d["text"]
        return (str(t.get("text", "")) if isinstance(t, dict) else str(t)), [], "text"
    if ct == 2 and "image" in d:
        pics = (d.get("image") or {}).get("pics") or []
        urls = [p.get("url", "") for p in pics if isinstance(p, dict) and p.get("url")]
        return "", urls, "image"
    if ct == 3 and "audio" in d:
        return "[语音消息]", [], "text"
    if "text" in d:
        t = d["text"]
        return (str(t.get("text", "")) if isinstance(t, dict) else str(t)), [], "text"
    if d.get("picUrl"):
        return "", [str(d["picUrl"])], "image"
    return "", [], ""


def message_content(msg: dict) -> dict | None:
    """取出 message['1']['6']['3'] 下的内容载荷（5 明文 / 1 base64）"""
    m1 = msg.get("1")
    if not isinstance(m1, dict):
        return None
    m6 = m1.get("6")
    if not isinstance(m6, dict):
        return None
    m63 = m6.get("3")
    if not isinstance(m63, dict):
        return None
    for key in ("5", "1"):
        got = decode_payload(m63.get(key))
        if got is not None:
            return got
    return None


def _meta_dict(raw) -> dict:
    if isinstance(raw, str):
        try:
            raw = json.loads(raw)
        except Exception:
            return {}
    return raw if isinstance(raw, dict) else {}


def message_id_of(msg: dict) -> str:
    """推送消息的服务端 ID，用于去重"""
    m1 = msg.get("1")
    m10 = m1.get("10") if isinstance(m1, dict) else None
    ids = []
    for meta in (m10, msg.get("4")):
        if not isinstance(meta, dict):
            continue
        for key in ("bizTag", "extJson"):
            mid = _meta_dict(meta.get(key)).get("messageId")
            if isinstance(mid, int) and mid > 0:
                ids.append(str(mid))
            elif isinstance(mid, str) and mid.strip() not in ("", "0", "-1"):
                ids.append(mid.strip())
    if isinstance(m1, dict):
        v = m1.get("3")
        if isinstance(v, int) and v > 0:
            ids.append(str(v))
        elif isinstance(v, str) and v.strip() not in ("", "0", "-1"):
            ids.append(v.strip())
    return ids[0] if ids else ""


def extract_item_id(msg: dict) -> str:
    """商品 ID：reminderUrl / bizTag / extJson / 卡片 JSON 里找"""
    m1 = msg.get("1") if isinstance(msg.get("1"), dict) else {}
    metas = [m1.get("10"), msg.get("4")]
    for meta in metas:
        if not isinstance(meta, dict):
            continue
        url = str(meta.get("reminderUrl") or "")
        if "itemId=" in url:
            return url.split("itemId=")[1].split("&")[0]
        for key in ("bizTag", "extJson"):
            item_id = _meta_dict(meta.get(key)).get("itemId")
            if item_id:
                return str(item_id)
    try:
        card = message_content(msg) or {}
        jump = (((card.get("dxCard") or {}).get("item") or {}).get("main") or {}).get("exContent", {})
        url = (((jump.get("button") or {}).get("intent") or {}).get("page") or {}).get("jumpUrl", "")
        if "itemId=" in str(url):
            return str(url).split("itemId=")[1].split("&")[0]
    except Exception:
        pass
    return ""


def extract_order_id(msg: dict) -> str:
    """平台订单号：付款卡片会带 orderId/tradeId，用于确认发货与评价"""
    m1 = msg.get("1") if isinstance(msg.get("1"), dict) else {}
    metas = [m1.get("10"), msg.get("4"), m1.get("1")]
    for meta in metas:
        if not isinstance(meta, dict):
            continue
        url = str(meta.get("reminderUrl") or "")
        for key in ("orderId=", "tradeId=", "bizOrderId="):
            if key in url:
                return url.split(key)[1].split("&")[0]
        for k in ("bizTag", "extJson"):
            d = _meta_dict(meta.get(k))
            for key in ("orderId", "tradeId", "bizOrderId"):
                if d.get(key):
                    return str(d[key])
    try:
        card = message_content(msg) or {}
        main = ((card.get("dxCard") or {}).get("item") or {}).get("main") or {}
        ex = main.get("exContent") or {}
        urls = [
            str((((ex.get("button") or {}).get("intent") or {}).get("page") or {}).get("jumpUrl", "")),
            str((ex.get("button") or {}).get("targetUrl", "")),
            str(main.get("targetUrl", "")),
        ]
        for url in urls:
            for key in ("orderId=", "tradeId=", "bizOrderId=", "order_detail?id="):
                if key in url:
                    hit = url.split(key)[1].split("&")[0]
                    if hit:
                        return hit
    except Exception:
        pass
    # 兜底：全消息正则（参照 GH）。付款卡片格式多变，PNG/卡片更新消息里的
    # 订单号可能藏在任意层级，用长数字模式兜底，避免漏单挂起。
    try:
        s = str(msg)
        for pat in (r'orderId[=:](\d{10,})', r'order_detail\?id=(\d{10,})',
                    r'bizOrderId[=:](\d{10,})', r'tradeId[=:](\d{10,})'):
            m = re.search(pat, s)
            if m:
                return m.group(1)
    except Exception:
        pass
    return ""


def extract_quantity(msg: dict) -> int:
    """从付款卡片里提取买家拍下的件数，多数量发货据此取 N 张卡券。

    GH order_service 从 priceVO.buyNum 取；付款卡片结构多变，这里先按常见
    键名结构化查找，再用正则兜底（buyNum / quantity / num=2 之类），拿不到
    按 1 件。注意订单号也可能是长数字，正则要带键名前缀，避免把订单号当数量。
    """
    try:
        def walk(o):
            if isinstance(o, dict):
                for k in ("buyNum", "buyAmount", "quantity", "itemQuantity", "skuNum"):
                    v = o.get(k)
                    if v not in (None, "", 0, "0"):
                        try:
                            n = int(str(v).strip())
                            if 0 < n < 1000:
                                return n
                        except Exception:
                            pass
                for v in o.values():
                    r = walk(v)
                    if r:
                        return r
            elif isinstance(o, list):
                for v in o:
                    r = walk(v)
                    if r:
                        return r
            return 0
        n = walk(msg)
        if n:
            return n
        s = str(msg)
        for pat in (r'buyNum["\':= ]+(\d{1,3})', r'quantity["\':= ]+(\d{1,3})'):
            m = re.search(pat, s, re.I)
            if m:
                n = int(m.group(1))
                if 0 < n < 1000:
                    return n
    except Exception:
        pass
    return 1


def is_system_tip(msg: dict) -> bool:
    """营销/任务提示类消息（msgArg1 == MsgTips），不当作聊天"""
    m1 = msg.get("1")
    m10 = m1.get("10") if isinstance(m1, dict) else None
    if not isinstance(m10, dict):
        return False
    return _meta_dict(m10.get("extJson")).get("msgArg1") == "MsgTips"


def parse_message(msg: dict, myid: str = "") -> dict | None:
    """把 WebSocket 推送的消息解析为统一结构"""
    try:
        m1 = msg.get("1")
        if isinstance(m1, dict):
            m10 = m1.get("10") if isinstance(m1.get("10"), dict) else {}
            chat_raw = m1.get("2", "")
            sender_raw = str(m10.get("senderUserId") or "")
            if m10.get("reminderContent") or m10:
                nickname = m10.get("senderNick") or m10.get("reminderTitle") or "买家"
            else:
                # 卡片消息：发送者在 1.1.1
                inner = m1.get("1") if isinstance(m1.get("1"), dict) else {}
                sender_raw = str(inner.get("1") or sender_raw)
                nickname = "系统"
        elif msg.get("4"):
            # 卡片更新消息（付款状态变更等），1 是字符串
            m10 = msg.get("4") if isinstance(msg.get("4"), dict) else {}
            chat_raw = msg.get("2", "")
            sender_raw = str(m10.get("senderUserId") or "")
            nickname = m10.get("reminderTitle") or "系统"
        else:
            return None

        chat_id = str(chat_raw).split("@")[0] if "@" in str(chat_raw) else str(chat_raw)
        sender = sender_raw.split("@")[0] if "@" in sender_raw else sender_raw
        if not chat_id:
            return None

        content_dict = message_content(msg)
        text, images, mtype = interpret_content(content_dict or {})
        reminder = str(m10.get("reminderContent") or "")
        # 对齐 GH is_plain_text_message：只有「内容载荷明确为文本、且不含 dxCard/
        # 图片/语音」才是普通聊天文本。买家手打「我已付款」属此类，绝不能触发发货。
        # 付款卡片更新消息 content_dict 为空或非纯文本，不会被判为 plain text。
        is_plain_text = False
        if isinstance(content_dict, dict) and not content_dict.get("dxCard"):
            ct = content_dict.get("contentType")
            if ct == 3 or "audio" in content_dict:
                is_plain_text = False
            elif ct == 2 or "image" in content_dict or "picUrl" in content_dict:
                is_plain_text = False
            elif ct == 1 and "text" in content_dict:
                is_plain_text = True
            elif "text" in content_dict and not images:
                is_plain_text = True
        if not text and not images:
            # 卡片消息没有可解码内容时，用提醒文案兜底（如「我已拍下」）
            text = reminder
        if not text and images:
            text = "[图片]"
        if not text and not images:
            return None
        if text == "[卡片消息]" and not images:
            card = message_content(msg) or {}
            title = (((card.get("dxCard") or {}).get("item") or {}).get("main") or {}).get("exContent", {}).get("title", "")
            text = f"[{title}]" if title else text

        ts = m1.get("5", 0) if isinstance(m1, dict) else msg.get("5", 0)
        ts_str = (datetime.fromtimestamp(ts / 1000).strftime("%Y-%m-%d %H:%M:%S")
                  if ts else datetime.now().strftime("%Y-%m-%d %H:%M:%S"))

        return {
            "chat_id": chat_id,
            "sender_id": sender,
            "nick": nickname,
            "content": text,
            "images": images,
            "msg_type": "image" if images else "text",
            "time": ts_str,
            "item_id": extract_item_id(msg),
            "order_id": extract_order_id(msg),
            "quantity": extract_quantity(msg),   # 买家拍下件数（多数量发货）
            "msg_id": message_id_of(msg),
            "is_self": bool(myid) and sender == myid,
            # 对齐 GH is_card_update_message：严格只认「卡片更新消息」结构——
            # message["1"] 是字符串 且 message["4"] 是 dict 且含 reminderContent。
            # 删掉旧的 `or bool(reminder)` 兜底：普通聊天文本的 reminderContent
            # 落在 message["1"]["10"] 里，会被误判为卡片消息，让买家手打
            # 「我已付款」骗发货（GH 无此兜底）。
            "is_card_update": (
                isinstance(msg.get("1"), str)
                and isinstance(msg.get("4"), dict)
                and "reminderContent" in msg["4"]
            ),
            "is_plain_text": is_plain_text,
            "raw": msg,
        }
    except Exception:
        return None


class AuthExpired(Exception):
    """Cookie / 登录态失效，需要用户重新扫码，不再自动重连"""


class RiskBlocked(Exception):
    """触发闲鱼风控（RGV587 / 被挤爆）。必须长冷却，短时间重试会越锁越久。"""
    def __init__(self, msg, cooldown=600):
        super().__init__(msg)
        self.cooldown = cooldown


class XianyuClient:
    """单个闲鱼账号的常驻客户端"""

    def __init__(self, account_id: int, cookie: str, on_message, on_status,
                 pull_orders=None, device_id: str = "", on_cookie=None,
                 get_token_cache=None, save_token_cache=None):
        self.account_id = account_id
        self.cookie = cookie
        self.on_message = on_message       # callback(account_id, parsed_msg)
        self.on_status = on_status         # callback(account_id, status, detail)
        self.pull_orders = pull_orders
        self.on_cookie = on_cookie         # callback(account_id, new_cookie, kind)
        # GH token 缓存：回调由 app 层提供（读写 DB）。缓存命中可省一次 mtop 调用，
        # 降低风控风险；device_id 变更或过期时缓存自动作废。
        self.get_token_cache = get_token_cache
        self.save_token_cache = save_token_cache
        self._token_cache_used = False   # 缓存 token 只用一次，重连强制重新取
        self.myid = parse_cookie(cookie).get("unb", "")
        # 设备指纹必须固定：每次重连换一个 device_id 会被闲鱼当成新设备，直接 RGV587
        self.device_id = device_id or gen_device_id(self.myid)
        self._stop = threading.Event()
        self._thread = None
        self._ws = None
        self._loop = None
        self._pending = {}
        self._bg = set()
        self._cid_cache = {}   # buyer_id -> 平台真实会话 cid（发货/致谢/网页回复共用）
        self._seen = {}
        self._seen_lock = threading.Lock()
        self._last_rx = time.time()
        self.status = "offline"
        self.last_error = ""
        self.token_kind = ""
        self.next_retry_at = 0


    # ---------- 生命周期 ----------
    def start(self):
        if self._thread and self._thread.is_alive():
            return
        self._stop.clear()
        self._thread = threading.Thread(target=self._run_loop, daemon=True)
        self._thread.start()

    def stop(self):
        self._stop.set()
        if self._ws and self._loop:
            try:
                asyncio.run_coroutine_threadsafe(self._ws.close(), self._loop)
            except Exception:
                pass

    def is_alive(self):
        return bool(self._thread and self._thread.is_alive())

    def _set_status(self, status, detail=""):
        self.status = status
        try:
            self.on_status(self.account_id, status, detail)
        except Exception:
            pass

    # ---------- 去重 ----------
    def _is_dup(self, msg_id: str) -> bool:
        if not msg_id:
            return False
        now = time.time()
        with self._seen_lock:
            if len(self._seen) > DEDUP_MAX:
                expired = [k for k, v in self._seen.items() if now - v > DEDUP_TTL]
                for k in expired:
                    self._seen.pop(k, None)
                if len(self._seen) > DEDUP_MAX:
                    self._seen.clear()
            if msg_id in self._seen and now - self._seen[msg_id] < DEDUP_TTL:
                return True
            self._seen[msg_id] = now
            return False

    def _run_loop(self):
        if websockets is None:
            self._set_status("error", "缺少 websockets 库")
            return
        backoff = RECONNECT_DELAY
        while not self._stop.is_set():
            try:
                asyncio.run(self._connect_and_listen())
                backoff = RECONNECT_DELAY
            except AuthExpired as e:
                # 登录态失效只能人工重新扫码，继续重连没有意义
                self.last_error = str(e)
                self._set_status("expired", f"登录态失效，请重新扫码登录（{e}）")
                return
            except RiskBlocked as e:
                # 风控冷却：不指数退避，也不立刻重试，避免把账号越锁越久
                self.last_error = str(e)
                backoff = max(60, int(e.cooldown))
                self.next_retry_at = time.time() + backoff
                self._set_status("risk", f"触发闲鱼风控，冷却 {backoff // 60} 分钟后自动重试（{e}）")
            except asyncio.CancelledError:
                pass
            except Exception as e:
                self.last_error = str(e)
                self._set_status("error", str(e)[:200])
                backoff = min(backoff * 2, 300)   # 指数退避，最多 5 分钟
                # 对齐 GH calculate_network_retry_delay：加 0~30% 随机抖动，
                # 避免多账号同时断线后在同一时刻一起重连、一起打 token 接口触发风控。
                backoff = round(backoff + random.uniform(0, backoff * 0.3), 1)
            if self._stop.is_set():
                break
            self.next_retry_at = time.time() + backoff
            self._set_status("reconnecting", f"{backoff} 秒后重连")
            if self._stop.wait(backoff):
                break

    async def _connect_and_listen(self):
        # 1. 取 IM token（GH token 缓存：进程内首次连接优先用 DB 缓存，省一次 mtop；
        #    缓存失效导致重连时强制重新取，绝不卡在过期缓存上）
        self._set_status("connecting", "获取 token")
        token = ""
        res = None
        if not getattr(self, "_token_cache_used", False) and self.get_token_cache:
            try:
                token = await asyncio.to_thread(self.get_token_cache) or ""
            except Exception:
                token = ""
            if token:
                self._token_cache_used = True   # 缓存只用一次，重连强制重载
        if not token:
            res = await asyncio.to_thread(xianyu_session.fetch_im_token, self.cookie, self.device_id)
            new_cookie = res.get("cookie_str") or ""
            if new_cookie and new_cookie != self.cookie:
                self.cookie = new_cookie
                if self.on_cookie:
                    try:
                        self.on_cookie(self.account_id, new_cookie, res.get("kind", ""))
                    except Exception:
                        pass
            kind = res.get("kind") or "fail"
            self.token_kind = kind
            if not res.get("ok"):
                msg = res.get("msg") or "token 获取失败"
                if kind == "session":
                    raise AuthExpired(msg)
                if kind == "risk":
                    raise RiskBlocked(msg, cooldown=600)
                if kind == "invalid":
                    raise AuthExpired(msg)
                raise RuntimeError(f"token: {msg}")
            token = res["token"]
            # 写回缓存（GH：token+device_id+20h 有效期）
            if self.save_token_cache:
                try:
                    await asyncio.to_thread(self.save_token_cache, token)
                except Exception:
                    pass
        if not self.myid:
            self.myid = parse_cookie(self.cookie).get("unb", "")

        # 2. 连接 WebSocket
        self._set_status("connecting", "连接中")
        extra_headers = {"User-Agent": UA, "Origin": "https://www.goofish.com"}
        async with websockets.connect(
            WS_URL, additional_headers=extra_headers,
            ping_interval=20, ping_timeout=15, open_timeout=30,
        ) as ws:
            self._ws = ws
            self._loop = asyncio.get_running_loop()
            self._pending.clear()

            # 3. 注册握手
            reg = {
                "lwp": "/reg",
                "headers": {
                    "cache-header": "app-key token ua wv",
                    "app-key": IM_APP_KEY, "token": token,
                    "ua": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36",
                    "dt": "j", "wv": "im:3,au:3,sy:6", "sync": "0,0;0;0;",
                    "did": self.device_id, "mid": gen_mid(),
                },
            }
            await ws.send(json.dumps(reg))
            await asyncio.sleep(0.8)
            now_ms = int(time.time() * 1000)
            sync = {
                "lwp": "/r/SyncStatus/ackDiff",
                "headers": {"mid": gen_mid()},
                "body": [{"pipeline": "sync", "tooLong2Tag": "PNM,1",
                          "channel": "sync", "topic": "sync", "highPts": 0,
                          "pts": now_ms * 1000, "seq": 0, "timestamp": now_ms}],
            }
            await ws.send(json.dumps(sync))
            self._last_rx = time.time()
            self._set_status("online", "已连接")
            self.last_error = ""

            hb = asyncio.create_task(self._heartbeat_loop(ws))
            try:
                async for raw in ws:
                    self._last_rx = time.time()
                    if self._stop.is_set():
                        break
                    self._handle_frame(raw, ws)
            finally:
                hb.cancel()
                self._ws = None
                # 连接断开时唤等待中的发送方
                for fut in list(self._pending.values()):
                    if not fut.done():
                        fut.set_exception(ConnectionError("连接已断开"))
                self._pending.clear()

    async def _heartbeat_loop(self, ws):
        """应用层心跳，同时兜住半开连接"""
        try:
            while not self._stop.is_set():
                await asyncio.sleep(HEARTBEAT_INTERVAL)
                if time.time() - self._last_rx > IDLE_TIMEOUT:
                    raise ConnectionError("长时间无数据，主动重连")
                await asyncio.wait_for(
                    ws.send(json.dumps({"lwp": "/!", "headers": {"mid": gen_mid()}})), timeout=5)
        except asyncio.CancelledError:
            pass
        except Exception as e:
            self.last_error = f"心跳失败: {e}"
            try:
                await ws.close()
            except Exception:
                pass

    # ---------- 收包 ----------
    def _handle_frame(self, raw, ws):
        try:
            obj = json.loads(raw)
        except Exception:
            return
        if not isinstance(obj, dict):
            return

        # 1) 业务回执：先唤醒等待方（发送/创建会话）
        headers = obj.get("headers")
        mid = str(headers.get("mid")) if isinstance(headers, dict) and headers.get("mid") else ""
        if mid and mid in self._pending:
            fut = self._pending.pop(mid, None)
            if fut and not fut.done():
                fut.set_result(obj)
            return

        # 2) ACK 确认，不回服务器会重推甚至断连
        try:
            ack = {"code": 200, "headers": {
                "mid": (headers or {}).get("mid", gen_mid()),
                "sid": (headers or {}).get("sid", ""),
            }}
            for key in ("app-key", "ua", "dt"):
                if isinstance(headers, dict) and key in headers:
                    ack["headers"][key] = headers[key]
            task = asyncio.create_task(ws.send(json.dumps(ack)))
            self._bg.add(task)
            task.add_done_callback(self._bg.discard)
        except Exception:
            pass

        # 3) 同步包：登录瞬间的离线消息
        body = obj.get("body")
        if isinstance(body, dict) and isinstance(body.get("syncPushPackage"), dict):
            for item in body["syncPushPackage"].get("data") or []:
                if not isinstance(item, dict):
                    continue
                payload = decode_payload(item.get("data"))
                if isinstance(payload, dict):
                    self._dispatch(payload)
            return

        self._dispatch(obj)

    def _dispatch(self, msg: dict):
        if is_system_tip(msg):
            return
        parsed = parse_message(msg, self.myid)
        if not parsed:
            return
        if self._is_dup(parsed.get("msg_id", "")):
            return
        try:
            self.on_message(self.account_id, parsed)
        except Exception:
            pass

    # ---------- 发送 ----------
    @staticmethod
    def _extract_cid(resp):
        """从 /r/SingleChatConversation/create 响应里提取真实会话 cid。

        闲鱼返回结构不固定，按 GH 的兼容顺序逐个尝试，返回不带 @goofish 的 cid。
        """
        try:
            if not isinstance(resp, dict):
                return ""
            body = resp.get("body")
            first = None
            if isinstance(body, list) and body and isinstance(body[0], dict):
                first = body[0]
            elif isinstance(body, dict):
                first = body
            if not isinstance(first, dict):
                return ""
            conv = None
            for key in ("singleChatConversation", "singleChatUserConversation", "data", "cid"):
                v = first.get(key)
                if isinstance(v, dict):
                    if isinstance(v.get("cid"), str):
                        conv = v
                        break
                    # singleChatUserConversation.singleChatConversation
                    nested = v.get("singleChatConversation")
                    if isinstance(nested, dict) and isinstance(nested.get("cid"), str):
                        conv = nested
                        break
                elif key == "cid" and isinstance(v, str):
                    return v.split("@")[0]
            if conv and isinstance(conv.get("cid"), str):
                return conv["cid"].split("@")[0]
        except Exception:
            pass
        return ""

    def create_chat_conversation(self, to_user_id: str, item_id: str, timeout: float = 12) -> tuple[str, str]:
        """向平台创建/获取与买家单聊的真实会话 cid（GH 同款）。

        主动发货前必须调用：服务端基于 (买家, 卖家, 商品) 幂等生成 cid，
        已存在则直接返回现有 cid。拿到它再发消息，买家才能在自己会话里看到。
        返回 (cid, err)；cid 为空表示失败，调用方应停止发货并记日志。
        """
        if not self._ws or not self._loop or self.status != "online":
            return "", "账号未在线，无法创建会话"
        if not to_user_id or not item_id:
            return "", "缺少买家ID或商品ID"

        async def _do():
            mid = gen_mid()
            msg = {
                "lwp": "/r/SingleChatConversation/create",
                "headers": {"mid": mid},
                "body": [{
                    "pairFirst": f"{to_user_id}@goofish",
                    "pairSecond": f"{self.myid}@goofish",
                    "bizType": "1",
                    "extension": {"itemId": str(item_id)},
                    "ctx": {"appVersion": "1.0", "platform": "web"},
                }],
            }
            fut = self._loop.create_future()
            self._pending[mid] = fut
            await self._ws.send(json.dumps(msg))
            try:
                resp = await asyncio.wait_for(fut, timeout=timeout)
            except asyncio.TimeoutError:
                self._pending.pop(mid, None)
                return "", "创建会话超时"
            cid = self._extract_cid(resp)
            if not cid:
                return "", "创建会话响应无 cid: " + json.dumps(resp, ensure_ascii=False)[:200]
            return cid, ""

        try:
            return asyncio.run_coroutine_threadsafe(_do(), self._loop).result(timeout=timeout + 5)
        except Exception as e:
            return "", str(e)

    def ensure_real_chat_id(self, buyer_id: str, item_id: str = "") -> str:
        """取买家的平台真实会话 cid，带缓存。

        所有「主动发给买家」的出口（发货/致谢/网页回复）都应先用它把
        buyer_id 换成真实 cid，否则消息发进空会话、回执成功但买家看不到。
        同一买家只创建一次，后续命中缓存。返回空串表示失败（调用方记日志）。
        """
        buyer_id = str(buyer_id or "").strip()
        if not buyer_id:
            return ""
        with self._seen_lock:
            cached = self._cid_cache.get(buyer_id)
        if cached:
            return cached
        cid, err = self.create_chat_conversation(buyer_id, item_id or "0")
        if cid:
            with self._seen_lock:
                self._cid_cache[buyer_id] = cid
            return cid
        print(f"[ensure_real_chat_id] acc={self.account_id} buyer={buyer_id} 失败: {err}")
        return ""

    def send_text(self, chat_id: str, to_user_id: str, content: str) -> tuple[bool, str]:
        """主动发文本消息（线程安全，供 Flask 接口调用）"""
        return self._send_threadsafe(chat_id, to_user_id, content)

    def send_images(self, chat_id: str, to_user_id: str, urls, width: int = 800,
                    height: int = 800) -> tuple[bool, str]:
        """发图片消息，urls 必须是闲鱼 CDN 地址（先用 xianyu_api.upload_to_cdn 上传）。

        闲鱼一条图片消息只带一张图，多张就发多条；单次最多 2 张（卡券上限）。
        """
        urls = [u for u in (urls or []) if u][:2]
        if not urls:
            return True, ""
        last_err = ""
        for u in urls:
            ok, err = self._send_image_once(chat_id, to_user_id, u, width, height)
            if not ok:
                last_err = err
        return (not last_err), last_err

    def _send_image_once(self, chat_id, to_user_id, url, width=800, height=800):
        if not to_user_id:
            return False, "缺少收件人 ID"

        async def _do():
            mid = gen_mid()
            msg_content = {
                "contentType": 2,
                "image": {"pics": [{"height": int(height or 800), "type": 0,
                                    "url": url, "width": int(width or 800)}]},
            }
            b64 = base64.b64encode(json.dumps(msg_content, ensure_ascii=False).encode()).decode()
            msg = {
                "lwp": "/r/MessageSend/sendByReceiverScope",
                "headers": {"mid": mid},
                "body": [
                    {"uuid": gen_uuid(), "cid": f"{chat_id}@goofish",
                     "conversationType": 1,
                     "content": {"contentType": 101, "custom": {"type": 1, "data": b64}},
                     "redPointPolicy": 0,
                     "extension": {"extJson": "{}"},
                     "ctx": {"appVersion": "1.0", "platform": "web"},
                     "mtags": {}, "msgReadStatusSetting": 1},
                    {"actualReceivers": [f"{to_user_id}@goofish", f"{self.myid}@goofish"]},
                ],
            }
            ws = self._ws
            if not ws:
                return False, "账号未在线"
            fut = self._loop.create_future()
            self._pending[mid] = fut
            await ws.send(json.dumps(msg))
            print(f"[send image] acc={self.account_id} cid={chat_id}@goofish to={to_user_id}@goofish mid={mid} url={url[:60]}")
            try:
                resp = await asyncio.wait_for(fut, timeout=10)
            except asyncio.TimeoutError:
                self._pending.pop(mid, None)
                print(f"[send image] acc={self.account_id} mid={mid} 回执超时(未确认送达，按已发出处理)")
                return True, ""
            blob = json.dumps(resp, ensure_ascii=False)
            for bad in ("CSI_FORBID", "FAIL_", "被拦截", "安全"):
                if bad in blob:
                    print(f"[send image] acc={self.account_id} mid={mid} 被拦截: {blob[:160]}")
                    return False, blob[:200]
            print(f"[send image] acc={self.account_id} mid={mid} 回执成功")
            return True, ""

        # 对齐 GH _send_image_msg_with_retry：失败重试，重试时用最新连接
        return self._send_with_retry(_do, kind="image")

    def _send_threadsafe(self, chat_id, to_user_id, content):
        if not self._ws or not self._loop or self.status != "online":
            return False, "账号未在线"
        if not to_user_id:
            return False, "缺少收件人 ID"

        async def _do_once():
            mid = gen_mid()
            msg_content = {"contentType": 1, "text": {"text": content}}
            b64 = base64.b64encode(json.dumps(msg_content, ensure_ascii=False).encode()).decode()
            msg = {
                "lwp": "/r/MessageSend/sendByReceiverScope",
                "headers": {"mid": mid},
                "body": [
                    {"uuid": gen_uuid(), "cid": f"{chat_id}@goofish",
                     "conversationType": 1,
                     "content": {"contentType": 101, "custom": {"type": 1, "data": b64}},
                     "redPointPolicy": 0,
                     "extension": {"extJson": "{}"},
                     "ctx": {"appVersion": "1.0", "platform": "web"},
                     "mtags": {}, "msgReadStatusSetting": 1},
                    {"actualReceivers": [f"{to_user_id}@goofish", f"{self.myid}@goofish"]},
                ],
            }
            ws = self._ws
            if not ws:
                return False, "账号未在线"
            fut = self._loop.create_future()
            self._pending[mid] = fut
            await ws.send(json.dumps(msg))
            # 对照 GH：打印发送目标与回执，便于核查「货发哪里去了 / 到底送达没有」
            print(f"[send text] acc={self.account_id} cid={chat_id}@goofish to={to_user_id}@goofish mid={mid} len={len(content)}")
            try:
                resp = await asyncio.wait_for(fut, timeout=10)
            except asyncio.TimeoutError:
                self._pending.pop(mid, None)
                print(f"[send text] acc={self.account_id} mid={mid} 回执超时(未确认送达，按已发出处理)")
                return True, ""     # 已发出，回执慢不当作失败
            blob = json.dumps(resp, ensure_ascii=False)
            for bad in ("CSI_FORBID", "FAIL_", "被拦截", "安全"):
                if bad in blob:
                    print(f"[send text] acc={self.account_id} mid={mid} 被拦截: {blob[:160]}")
                    return False, blob[:200]
            print(f"[send text] acc={self.account_id} mid={mid} 回执成功")
            return True, ""

        # 对齐 GH _send_msg_with_retry：失败重试 5 次、间隔 2 秒，
        # 每次重试都重新检查连接（重连后用新 ws），避免连接半开时一次失败就漏发。
        return self._send_with_retry(_do_once, kind="text")

    def _send_with_retry(self, do_once, kind="msg", max_retries=5, retry_delay=2):
        """发送重试公共壳（对齐 GH）：失败后换最新连接重试。返回值 (ok, err)。"""
        last_err = ""
        for attempt in range(max_retries + 1):
            if not self._ws or not self._loop or self.status != "online":
                # 等一小会儿看是否重连完成，再决定是否继续
                if attempt < max_retries:
                    time.sleep(min(retry_delay, 3))
                    continue
                return False, last_err or "账号未在线"
            try:
                ok, err = asyncio.run_coroutine_threadsafe(do_once(), self._loop).result(timeout=15)
                if ok:
                    if attempt > 0:
                        print(f"[send {kind}] acc={self.account_id} 重试第{attempt}次发送成功")
                    return True, ""
                last_err = err or "发送失败"
            except Exception as e:
                last_err = str(e)
            if attempt >= max_retries:
                break
            print(f"[send {kind}] acc={self.account_id} 发送失败(第{attempt+1}次): {last_err}，{retry_delay}秒后重试")
            time.sleep(retry_delay)
        return False, last_err or "重试耗尽仍失败"
