#!/usr/bin/env python3.11
# -*- coding: utf-8 -*-
"""
闲鱼扫码登录模块（基于 passport 二维码协议，参考 goofish-client）。
流程：generate 生成二维码 -> 前端展示 -> query 轮询状态 -> CONFIRMED 后提取 cookie + 昵称。
每个二维码用独立 requests.Session，保证多账号 cookie 不串。
"""
import io
import time
import base64
import hashlib
import secrets
import threading
import requests

import xianyu_session

# ---------------- 常量 ----------------
PASSPORT_BASE = "https://passport.goofish.com"
MTOP_BASE = "https://h5api.m.goofish.com"
# 登录页接口统一用 Chrome/146 Windows（对齐 GH 登录页实测），
# 不再用旧的 Mac Chrome/120，避免与 hasLogin / login.do 的 UA 不一致触发风控。
UA = xianyu_session.LOGIN_PAGE_UA
GEN_URL = PASSPORT_BASE + "/newlogin/qrcode/generate.do"
QUERY_URL = PASSPORT_BASE + "/newlogin/qrcode/query.do"
NAV_API = "mtop.idle.web.user.page.nav"
NAV_URL = f"{MTOP_BASE}/h5/{NAV_API}/1.0/"
APP_KEY = "34839810"

GEN_PARAMS = {
    "appName": "xianyu", "fromSite": "77", "appEntrance": "web",
    "mainPage": "false", "isMobile": "false", "lang": "zh_CN",
    "bx_et": "not_loaded", "umidTag": "SERVER",
}
PASSPORT_HEADERS = {"User-Agent": UA, "Referer": "https://www.goofish.com/"}
QUERY_HEADERS = {
    "User-Agent": UA,
    "Content-Type": "application/x-www-form-urlencoded",
    "Origin": PASSPORT_BASE,
    "Referer": PASSPORT_BASE + "/",
}

# 状态映射
STATUS_MAP = {
    "NEW": "waiting", "SCANED": "scanned", "CONFIRMED": "confirmed",
    "CANCELED": "cancelled", "EXPIRED": "expired", "ERROR": "error",
}

# 会话池：qr_id -> {session, t, ck, created, last_poll}
_SESSIONS = {}
_LOCK = threading.Lock()
TTL = 5 * 60  # 二维码 5 分钟有效


def _cleanup():
    """清理过期会话"""
    now = time.time()
    expired = [k for k, v in _SESSIONS.items() if now - v["created"] > TTL]
    for k in expired:
        _SESSIONS.pop(k, None)


def generate():
    """生成二维码。返回 (qr_id, qr_image_base64, error)"""
    session = requests.Session()
    try:
        r = session.get(GEN_URL, params=GEN_PARAMS, headers=PASSPORT_HEADERS, timeout=15)
        j = r.json()
        data = j.get("content", {}).get("data", {})
        code_content = data.get("codeContent", "")
        t = data.get("t")
        ck = data.get("ck", "")
        if not code_content or not t:
            return None, None, "二维码生成失败：" + str(j.get("content", {}).get("msg", ""))
        # 生成二维码图片
        import qrcode
        img = qrcode.make(code_content)
        buf = io.BytesIO()
        img.save(buf, format="PNG")
        qr_b64 = base64.b64encode(buf.getvalue()).decode()
        qr_id = secrets.token_urlsafe(16)
        with _LOCK:
            _cleanup()
            _SESSIONS[qr_id] = {
                "session": session, "t": str(t), "ck": ck,
                "created": time.time(), "last_poll": 0,
            }
        return qr_id, qr_b64, None
    except Exception as e:
        return None, None, f"生成二维码异常：{e}"


def query(qr_id):
    """
    查询扫码状态。
    返回 dict: {status, message, cookie, nickname, account}
      status: waiting/scanned/confirmed/cancelled/expired/error/notfound
    """
    with _LOCK:
        _cleanup()
        s = _SESSIONS.get(qr_id)
    if not s:
        return {"status": "expired", "message": "二维码已失效，请重新生成"}

    session, t, ck = s["session"], s["t"], s["ck"]
    qdata = {
        "appName": "xianyu", "fromSite": "77", "t": t, "ck": ck,
        "appEntrance": "web", "mainPage": "false", "isMobile": "false",
        "lang": "zh_CN", "umidTag": "SERVER", "isIframe": "true",
        "defaultView": "password", "bx_et": "not_loaded",
    }
    try:
        r = session.post(QUERY_URL, data=qdata, headers=QUERY_HEADERS, timeout=15)
        j = r.json()
        data = j.get("content", {}).get("data", {})
        qr_status = data.get("qrCodeStatus", "")
        status = STATUS_MAP.get(qr_status, "error")
    except Exception as e:
        return {"status": "error", "message": f"查询失败：{e}"}

    if status == "confirmed":
        # 从 session 提取完整 cookie
        cookie = "; ".join(f"{k}={v}" for k, v in session.cookies.get_dict().items())
        # 关键：passport 登录后只会拿到 passport 域的 Cookie，
        # 还缺 goofish.com 的 _m_h5_tk / cookie2 等，必须再访问一次主站补全，
        # 否则账号加进来能"登录成功"但长连接永远取不到 token。
        cookie = _full_cookie(session, cookie)
        nickname = _get_nickname(session, cookie)
        with _LOCK:
            _SESSIONS.pop(qr_id, None)  # 一次性消费
        return {
            "status": "confirmed", "message": "登录成功",
            "cookie": cookie, "nickname": nickname, "account": nickname or "",
        }
    if status == "waiting":
        return {"status": "waiting", "message": "等待扫码"}
    if status == "scanned":
        return {"status": "scanned", "message": "已扫描，请在手机上确认登录"}
    if status == "cancelled":
        with _LOCK:
            _SESSIONS.pop(qr_id, None)
        return {"status": "cancelled", "message": "已取消登录"}
    if status == "expired":
        with _LOCK:
            _SESSIONS.pop(qr_id, None)
        return {"status": "expired", "message": "二维码已过期，请重新生成"}
    return {"status": "error", "message": "查询异常，请重试"}


def _full_cookie(session, cookie):
    """补全主站 Cookie：访问 goofish.com + 调一次 mtop 拿到 _m_h5_tk。

    扫码登录只有 passport 的 Cookie，没有主站的 _m_h5_tk / cookie2 等，
    直接拿去连 IM 会报"令牌为空"，账号看起来登录成功却监听不了。
    """
    ck = cookie
    headers = {"User-Agent": UA, "Referer": "https://www.goofish.com/"}
    try:
        r = session.get("https://www.goofish.com/", headers=headers, timeout=15,
                        allow_redirects=True)
        new = xianyu_session.set_cookie_dict(r)
        if new:
            ck = _merge(ck, new)
    except Exception:
        pass
    # 用一次 mtop 调用触发 FAIL_SYS_TOKEN_EMPTY，服务端会下发新的 _m_h5_tk
    try:
        res = xianyu_session.mtop_raw(ck, "mtop.idle.web.xyh.item.list",
                                      {"pageNumber": 1, "rowsPerPage": 1})
        if res.get("cookie_str"):
            ck = res["cookie_str"]
    except Exception:
        pass
    # session 里其它域（.taobao.com 等）的 Cookie 也并进来
    jar = {}
    try:
        for c in session.cookies:
            jar[c.name] = c.value
    except Exception:
        pass
    return _merge(ck, jar) if jar else ck


def _merge(cookie, new):
    from xianyu_api import merge_cookie
    return merge_cookie(cookie, new or {})


def _get_nickname(session, cookie):
    """登陆成功后尽力获取账号昵称（mtop user nav）。失败返回空串不影响主流程。"""
    try:
        # 从 cookie 提取 _m_h5_tk token
        token = ""
        for part in cookie.split(";"):
            if part.strip().startswith("_m_h5_tk="):
                token = part.strip().split("=", 1)[1].split("_")[0]
                break
        data = "{}"
        t = str(int(time.time() * 1000))
        sign = hashlib.md5(f"{token}&{t}&{APP_KEY}&{data}".encode()).hexdigest()
        params = {
            "appKey": APP_KEY, "jsv": "2.7.2", "dataType": "json",
            "type": "originaljson", "sessionOption": "AutoLoginOnly",
            "t": t, "v": "1.0", "accountSite": "xianyu",
            "api": NAV_API, "sign": sign,
        }
        h = {"User-Agent": UA, "Referer": "https://www.goofish.com/", "Cookie": cookie}
        r = session.get(NAV_URL, params=params, data={"data": data}, headers=h, timeout=10)
        j = r.json()
        # 昵称可能在多个位置
        module = j.get("data", {}).get("module", {}) or j.get("module", {})
        for key in ("user", "baseInfo", "userInfo"):
            obj = module.get(key, {}) if isinstance(module, dict) else {}
            if isinstance(obj, dict):
                for nk in ("nickname", "nick", "displayName", "userName"):
                    if obj.get(nk):
                        return str(obj[nk])
        return ""
    except Exception:
        return ""
