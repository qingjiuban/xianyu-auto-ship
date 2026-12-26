# -*- coding: utf-8 -*-
"""闲鱼登录态 / 令牌管理（学习自 zhinianboke/xianyu-auto-reply）

解决三类问题，对应三种状态：

1. 令牌过期（FAIL_SYS_TOKEN_EXOIRED / EXPIRED / EMPTY）
   响应头会下发新的 `_m_h5_tk`，合并回 Cookie 后重新签名重试即可，不需要用户重新登录。
2. 登录态失效（FAIL_SYS_SESSION_EXPIRED / 未登录）
   只能重新扫码，长连接要停下来，避免无意义重连。
3. 风控拦截（FAIL_SYS_USER_VALIDATE / RGV587 / 被挤爆 / punish）
   闲鱼按 IP + 设备指纹限流，短时间猛重试只会越锁越久：
   必须冷却（默认 10 分钟起），期间不要取 token。

另有 hasLogin.do 主动续期：定期调一次，让 sgcookie / tracknick / csg 等
长期 Cookie 滚动更新，Cookie 才能长期不失效。这是「账户续期」的核心。

所有函数都是同步的（requests），由请求线程或后台线程直接调用。
"""
from __future__ import annotations

import json
import random
import time

import requests

from xianyu_api import APP_KEY, UA, generate_sign, merge_cookie, parse_cookie

IM_APP_KEY = "444e9908a51d1cb236a27862abc769c9"
IM_TOKEN_API = "mtop.taobao.idlemessage.pc.login.token"
H5_BASE = "https://h5api.m.goofish.com/h5"
HAS_LOGIN_URL = "https://passport.goofish.com/newlogin/hasLogin.do"
# 三级续期链路（学习自 GH cookie_renew_api_service）：hasLogin → silentHasLogin → setLoginSettings
SILENT_HAS_LOGIN_URL = "https://passport.goofish.com/newlogin/silentHasLogin.do"
SET_LOGIN_SETTINGS_URL = "https://passport.goofish.com/ac/account/setLoginSettings.do"
# 登录页接口统一用 Chrome/146（GH 实测），与 mtop 接口的 Chrome/120 按场景区分
LOGIN_PAGE_UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
                 "(KHTML, like Gecko) Chrome/146.0.0.0 Safari/537.36")

# 令牌过期：可自动续期
TOKEN_MARKERS = ("FAIL_SYS_TOKEN_EXOIRED", "FAIL_SYS_TOKEN_EXPIRED",
                 "FAIL_SYS_TOKEN_EMPTY", "令牌过期", "令牌为空")
# 登录态失效：只能重新扫码
SESSION_MARKERS = ("FAIL_SYS_SESSION_EXPIRED", "FAIL_SYS_SESSION_EXOIRED",
                   "SESSION_EXPIRED", "Session过期", "请登录", "登录已失效",
                   "FAIL_SYS_USER_LOGIN")
# 风控：冷却，不要猛重试
RISK_MARKERS = ("FAIL_SYS_USER_VALIDATE", "RGV587", "被挤爆", "FAIL_SYS_ILLEGAL_ACCESS",
                "FAIL_BIZ_WUA_IS_MACHINE", "punish", "captcha", "validate")

# 必需字段：缺 unb 连账号是谁都不知道，直接判定不可用
REQUIRED_FIELDS = ("unb",)

KIND_TEXT = {
    "ok": "登录态正常",
    "token": "令牌已过期（可自动续期）",
    "session": "登录态失效，需重新扫码",
    "risk": "触发闲鱼风控（被挤爆），需冷却",
    "invalid": "Cookie 不完整",
    "network": "网络异常",
    "fail": "接口返回异常",
}


# ---------------- Cookie 工具 ----------------

def set_cookie_dict(resp) -> dict:
    """从响应里逐条解析 Set-Cookie（requests 的 headers.get 会把多条拼成一条，
    遇到 Expires 里的逗号就切坏了，必须用 raw.headers.getlist）。"""
    out = {}
    try:
        lines = resp.raw.headers.getlist("Set-Cookie")
    except Exception:
        lines = []
    if not lines:
        raw = resp.headers.get("Set-Cookie", "")
        lines = [x for x in raw.split(", ") if "=" in x]
    for line in lines:
        head = (line or "").split(";")[0]
        if "=" not in head:
            continue
        k, v = head.split("=", 1)
        k = k.strip()
        if k:
            out[k] = v.strip()
    return out


def ret_list(data) -> list:
    if not isinstance(data, dict):
        return []
    ret = data.get("ret") or []
    if isinstance(ret, str):
        return [ret]
    return [str(x) for x in ret]


def classify(ret: list, http_status: int = 200) -> str:
    s = " ".join(ret)
    if "SUCCESS" in s:
        return "ok"
    if any(m in s for m in TOKEN_MARKERS):
        return "token"
    if any(m in s for m in SESSION_MARKERS):
        return "session"
    if any(m in s for m in RISK_MARKERS):
        return "risk"
    if http_status and http_status >= 500:
        return "network"
    return "fail"


def cookie_fields(cookie: str) -> dict:
    """只返回字段名与长度，绝不回传明文，便于诊断。"""
    d = parse_cookie(cookie)
    return {k: len(v or "") for k, v in d.items()}


def missing_fields(cookie: str) -> list:
    """必需字段只有 unb：连账号身份都没有才叫不可用。

    _m_h5_tk 缺失不算致命 —— 第一次调用 mtop 会返回
    FAIL_SYS_TOKEN_EMPTY 并在 Set-Cookie 下发新的，重签重试即可拿到。
    """
    d = parse_cookie(cookie)
    return [k for k in REQUIRED_FIELDS if not d.get(k)]


# ---------------- mtop 请求 ----------------

def mtop_raw(cookie: str, api: str, data: dict, *, version: str = "1.0",
             extra_params: dict | None = None, extra_headers: dict | None = None,
             timeout: int = 20) -> dict:
    """单次 mtop 调用，返回 {ok, json, ret, kind, cookie_str, cookies, error}"""
    ck = parse_cookie(cookie)
    tk = ck.get("_m_h5_tk", "")
    signing = tk.split("_")[0] if tk else ""
    t = str(int(time.time() * 1000))
    data_val = json.dumps(data, separators=(",", ":"), ensure_ascii=False)
    params = {
        "jsv": "2.7.2", "appKey": APP_KEY, "t": t,
        "sign": generate_sign(t, signing, data_val), "v": version,
        "type": "originaljson", "accountSite": "xianyu", "dataType": "json",
        "timeout": "20000", "api": api, "sessionOption": "AutoLoginOnly",
        "spm_cnt": "a21ybx.im.0.0",
    }
    if extra_params:
        params.update(extra_params)
    headers = {
        "accept": "application/json",
        "accept-language": "zh-CN,zh;q=0.9,en;q=0.8",
        "content-type": "application/x-www-form-urlencoded",
        "origin": "https://www.goofish.com",
        "referer": "https://www.goofish.com/",
        "user-agent": UA,
        "cookie": (cookie or "").replace("\n", "").replace("\r", ""),
    }
    if extra_headers:
        headers.update(extra_headers)
    try:
        r = requests.post(f"{H5_BASE}/{api}/{version}/", params=params,
                          data={"data": data_val}, headers=headers, timeout=timeout)
    except Exception as e:
        return {"ok": False, "json": {}, "ret": [], "kind": "network",
                "cookie_str": cookie, "cookies": {}, "error": str(e)[:200]}

    try:
        j = r.json()
    except Exception:
        j = {}
    ret = ret_list(j)
    kind = classify(ret, r.status_code)
    new = set_cookie_dict(r)
    return {"ok": kind == "ok", "json": j, "ret": ret, "kind": kind,
            "cookie_str": merge_cookie(cookie, new), "cookies": new,
            "error": " ".join(ret)}


def mtop(cookie: str, api: str, data: dict, *, version: str = "1.0",
         retries: int = 3, **kw) -> dict:
    """带令牌自动续期的 mtop 调用。

    命中「令牌过期」时，用响应 Set-Cookie 里的新 `_m_h5_tk` 重签重试；
    其它错误立即返回，并把最终 Cookie 一并带回去，调用方应写库。
    """
    cur = cookie
    last = {}
    for _ in range(max(1, retries)):
        last = mtop_raw(cur, api, data, version=version, **kw)
        cur = last.get("cookie_str") or cur
        if last["kind"] != "token":
            break
        time.sleep(0.3)
    last["cookie_str"] = cur
    return last


# ---------------- IM Token ----------------

def fetch_im_token(cookie: str, device_id: str) -> dict:
    """取长连接令牌，自动处理令牌过期 / 风控 / 登录失效。

    返回 {ok, token, cookie_str, kind, msg}
    """
    miss = missing_fields(cookie)
    if miss:
        return {"ok": False, "token": "", "cookie_str": cookie, "kind": "invalid",
                "msg": f"Cookie 缺少字段：{', '.join(miss)}，请重新导出完整 Cookie"}

    cur = cookie
    token = ""
    last = {}
    for _ in range(3):
        res = mtop_raw(cur, IM_TOKEN_API, {"appKey": IM_APP_KEY, "deviceId": device_id},
                       version="1.0",
                       extra_params={"dangerouslySetWindvaneParams": "%5Bobject%20Object%5D",
                                     "smToken": "token", "queryToken": "sm", "sm": "sm",
                                     "spm_pre": "a21ybx.home.sidebar.1.4c053da6vYwnmf",
                                     "log_id": "4c053da6vYwnmf"},
                       extra_headers={"sec-fetch-dest": "empty", "sec-fetch-mode": "cors",
                                      "sec-fetch-site": "same-site"})
        cur = res.get("cookie_str") or cur
        data = (res.get("json") or {}).get("data") or {}
        token = (data.get("accessToken") or "") if isinstance(data, dict) else ""
        last = res
        if token:
            return {"ok": True, "token": token, "cookie_str": cur, "kind": "ok", "msg": ""}
        if res["kind"] == "token":
            time.sleep(0.4)
            continue
        break

    kind = last.get("kind") or "fail"
    msg = last.get("error") or KIND_TEXT.get(kind, "取 token 失败")
    if kind == "ok":
        kind, msg = "fail", "接口成功但未返回 accessToken（Cookie 可能不完整或需滑块）"
    return {"ok": False, "token": "", "cookie_str": cur, "kind": kind, "msg": msg}


# ---------------- hasLogin.do 主动续期 ----------------

def has_login(cookie: str) -> dict:
    """调 hasLogin.do 续期长期 Cookie（sgcookie/tracknick/csg/unb 等）。

    返回 {ok, cookie_str, msg, cookies}
    """
    d = parse_cookie(cookie)
    if not d.get("unb"):
        return {"ok": False, "cookie_str": cookie, "msg": "Cookie 缺少 unb，无法续期", "cookies": {}}

    now_ms = str(int(time.time() * 1000))
    page_trace_id = f"21504{now_ms}{random.randint(100000, 999999)}"
    params = {"appName": "xianyu", "fromSite": "77"}
    headers = {
        "accept": "application/json, text/plain, */*",
        "accept-language": "zh-CN",
        "content-type": "application/x-www-form-urlencoded",
        "sec-ch-ua": '"Chromium";v="145", "Not:A-Brand";v="99"',
        "sec-ch-ua-mobile": "?0",
        "sec-ch-ua-platform": '"Windows"',
        "bx-v": "2.5.31",
        "user-agent": LOGIN_PAGE_UA,
        "referer": ("https://passport.goofish.com/mini_login.htm?lang=zh_cn&appName=xianyu"
                    "&appEntrance=web&styleType=vertical&bizParams=&notLoadSsoView=false"
                    f"&notKeepLogin=false&isMobile=false&qrCodeFirst=false&stie=77&rnd={random.random()}"),
        "cookie": (cookie or "").replace("\n", "").replace("\r", ""),
    }
    if d.get("XSRF-TOKEN"):
        headers["x-xsrf-token"] = d["XSRF-TOKEN"]

    body = (f"hid={d.get('unb','')}"
            "&ltl=true&appName=xianyu&appEntrance=web"
            f"&_csrf_token={d.get('_tb_token_','')}"
            f"&umidToken={d.get('_uab_collina','') or d.get('cna','')}"
            f"&hsiz={d.get('cookie2','')}"
            "&bizParams=taobaoBizLoginFrom%3Dweb%26renderRefer%3Dhttps%253A%252F%252Fwww.goofish.com%252F"
            "&mainPage=false&isMobile=false&lang=zh_CN&returnUrl=&fromSite=77&isIframe=true"
            "&documentReferer=https%3A%2F%2Fwww.goofish.com%2F"
            f"&defaultView=hasLogin&umidTag=SERVER&deviceId=&pageTraceId={page_trace_id}")

    try:
        r = requests.post(HAS_LOGIN_URL, params=params, data=body, headers=headers,
                          timeout=20, allow_redirects=False)
    except Exception as e:
        return {"ok": False, "cookie_str": cookie, "msg": f"网络异常：{str(e)[:120]}", "cookies": {}}

    new = set_cookie_dict(r)
    merged = merge_cookie(cookie, new)
    try:
        j = r.json()
    except Exception:
        j = {}
    content = (j or {}).get("content") if isinstance(j, dict) else None
    ok = bool(isinstance(content, dict) and content.get("success"))
    if ok:
        msg = f"hasLogin 已确认，更新 {len(new)} 个 Cookie 字段"
    elif new:
        # 收紧判据（对齐 GH）：只有 content.success 才算成功。
        # 服务端偶尔会顺带下发无关 Set-Cookie（如 _m_h5_tk），不能据此宣称续期成功，
        # 更不能把这种「假成功」的新 Cookie 覆盖掉正常的登录态。
        msg = f"hasLogin 未确认成功（仅刷新 {len(new)} 个字段，不计为续期成功）"
    else:
        msg = f"hasLogin 失败：{((content or {}).get('data') or {}).get('titleMsg') or '无返回'}"
    return {"ok": ok, "cookie_str": merged, "msg": msg, "cookies": new}


def _raw_set_cookie_lines(resp) -> list:
    """拿到未拼接的 Set-Cookie 原始行（含 Max-Age 等属性），用于过滤删除操作。"""
    try:
        return list(resp.raw.headers.getlist("Set-Cookie"))
    except Exception:
        return [x for x in (resp.headers.get("Set-Cookie") or "").split(", ") if "=" in x]


def silent_has_login(cookie: str) -> dict:
    """GH 第 2 级：silentHasLogin.do 续短登录 Cookie。"""
    params = {"documentReferer": "https://www.goofish.com/", "appName": "xianyu",
              "appEntrance": "xianyu_sdkSilent", "fromSite": "0", "ltl": "true"}
    headers = {
        "accept": "*/*", "accept-language": "zh-CN,zh;q=0.9",
        "cache-control": "no-cache", "pragma": "no-cache",
        "sec-ch-ua": '"Google Chrome";v="146", "Not=A?Brand";v="8"',
        "sec-ch-ua-mobile": "?0", "sec-ch-ua-platform": '"Windows"',
        "sec-fetch-dest": "empty", "sec-fetch-mode": "cors",
        "sec-fetch-site": "same-site",
        "referer": "https://www.goofish.com/",
        "user-agent": LOGIN_PAGE_UA,
        "cookie": (cookie or "").replace("\n", "").replace("\r", ""),
    }
    try:
        r = requests.post(SILENT_HAS_LOGIN_URL, params=params, headers=headers,
                          timeout=20, allow_redirects=False)
    except Exception as e:
        return {"ok": False, "cookie_str": cookie, "cookies": {}, "msg": f"网络异常：{str(e)[:100]}"}
    new = set_cookie_dict(r)
    try:
        j = r.json()
    except Exception:
        j = {}
    content = (j or {}).get("content") if isinstance(j, dict) else None
    ok = bool(isinstance(content, dict) and content.get("success"))
    return {"ok": ok, "cookie_str": merge_cookie(cookie, new), "cookies": new,
            "msg": ("短登录已确认" if ok else "短登录未确认") + f"（{len(new)} 个字段）"}


def set_login_settings(cookie: str) -> dict:
    """GH 第 3 级：setLoginSettings.do 续长登录 Cookie（havana_lgc2_77，30 天）。

    只有返回有效的（非 Max-Age=0 删除）Set-Cookie 才算真正续期成功——这是 GH
    明确采用的判据，可避免「登录态其实已失效却显示续期成功」。
    """
    params = {"fromSite": "77", "appName": "xianyu", "bizEntrance": "web"}
    headers = {
        "accept": "application/json, text/plain, */*",
        "accept-language": "zh-CN,zh;q=0.9,en;q=0.8",
        "content-type": "application/x-www-form-urlencoded",
        "referer": "https://www.goofish.com/",
        "sec-ch-ua": '"Google Chrome";v="146", "Not=A?Brand";v="8"',
        "sec-ch-ua-mobile": "?0", "sec-ch-ua-platform": '"Windows"',
        "sec-fetch-dest": "empty", "sec-fetch-mode": "cors",
        "sec-fetch-site": "same-site",
        "user-agent": LOGIN_PAGE_UA,
        "cookie": (cookie or "").replace("\n", "").replace("\r", ""),
    }
    try:
        r = requests.post(SET_LOGIN_SETTINGS_URL, params=params, data="status=0",
                          headers=headers, timeout=20, allow_redirects=False)
    except Exception as e:
        return {"ok": False, "cookie_str": cookie, "cookies": {},
                "msg": f"网络异常：{str(e)[:100]}"}
    # 过滤掉 Max-Age=0 / 1970 的删除操作，只保留真正下发的长登录 Cookie
    new = {}
    for line in _raw_set_cookie_lines(r):
        if "Max-Age=0" in line or "1970" in line:
            continue
        head = (line or "").split(";")[0]
        if "=" not in head:
            continue
        k, v = head.split("=", 1)
        if k.strip() and v.strip():
            new[k.strip()] = v.strip()
    ok = bool(new)
    return {"ok": ok, "cookie_str": merge_cookie(cookie, new), "cookies": new,
            "msg": ("长登录已刷新：" + ", ".join(new.keys())) if ok else "长登录未下发新 Cookie"}


def renew_login(cookie: str) -> dict:
    """三级续期链路（学习 GH）：hasLogin → silentHasLogin → setLoginSettings。

    判据收紧：以 setLoginSettings 是否刷新长登录 Cookie 为主，hasLogin 业务
    success 为辅；不再「有任意 Set-Cookie 就算成功」。
    返回 {ok, cookie_str, msg, cookies, steps, long_login_ok}
    """
    if not (cookie or "").strip():
        return {"ok": False, "cookie_str": cookie, "msg": "Cookie 为空",
                "cookies": {}, "steps": [], "long_login_ok": False}
    cur, steps, all_new, results = cookie, [], {}, []
    for fn, label in ((has_login, "hasLogin"), (silent_has_login, "silentHasLogin"),
                      (set_login_settings, "setLoginSettings")):
        try:
            r = fn(cur)
        except Exception as e:
            r = {"ok": False, "cookie_str": cur, "cookies": {},
                 "msg": f"异常 {str(e)[:80]}"}
        results.append(r)
        cur = r.get("cookie_str") or cur
        all_new.update(r.get("cookies") or {})
        steps.append(f"{label}: {r.get('msg', '')}")
    long_ok = bool(results[2].get("ok"))
    confirmed = bool(results[0].get("ok") or results[1].get("ok"))
    ok = bool(long_ok or confirmed)
    msg = ("长登录已刷新" if long_ok else ("登录态已确认" if confirmed else "续期未获确认"))
    return {"ok": ok, "cookie_str": cur, "msg": msg, "cookies": all_new,
            "steps": steps, "long_login_ok": long_ok}


# ---------------- 综合自检 ----------------

def probe(cookie: str, device_id: str, *, renew_cookie: bool = True) -> dict:
    """一次完整体检：hasLogin 续 Cookie → 取 IM token。

    UI 的「续期」按钮和后台定时任务都走这里，得到的 cookie_str 直接写库。
    返回 {ok, kind, msg, cookie_str, token, renewed, detail}
    """
    if not (cookie or "").strip():
        return {"ok": False, "kind": "invalid", "msg": "Cookie 为空", "cookie_str": cookie,
                "token": "", "renewed": False}
    miss = missing_fields(cookie)
    if miss:
        return {"ok": False, "kind": "invalid",
                "msg": f"Cookie 缺少字段：{', '.join(miss)}", "cookie_str": cookie,
                "token": "", "renewed": False}

    cur = cookie
    renew_msg = ""
    renewed = False
    if renew_cookie:
        hl = renew_login(cur)
        if hl.get("cookie_str"):
            cur = hl["cookie_str"]
        renew_msg = hl.get("msg", "")
        renewed = bool(hl.get("ok"))

    res = fetch_im_token(cur, device_id)
    cur = res.get("cookie_str") or cur
    return {"ok": bool(res.get("ok")), "kind": res.get("kind", "fail"),
            "msg": res.get("msg") or renew_msg, "cookie_str": cur,
            "token": res.get("token", ""), "renewed": renewed,
            "detail": renew_msg}
