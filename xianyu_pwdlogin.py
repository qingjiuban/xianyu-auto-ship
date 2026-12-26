# -*- coding: utf-8 -*-
"""
闲鱼账号密码登录（协议化，学习自 zhinianboke/xianyu-auto-reply）

流程（与 GH 项目一致）：
1. password2：登录页 JS 同款 RSA PKCS#1 v1.5 公钥加密（公钥写死，闲鱼改版需替换）
2. POST passport.goofish.com/newlogin/login.do（appName=xianyu&fromSite=77）
3. 响应四分支：滑块 / 直接成功 / 人脸 / 失败
4. 成功后访问 goofish.com 首页补齐 cookie2 等，拼成完整 Cookie 串

局限（如实告知用户）：
- 触发滑块（FAIL_SYS_USER_VALIDATE）时，GH 靠付费打码接口解 x5sec，本项目不接打码，
  直接提示改用扫码登录；
- 触发人脸（iframeRedirect mini_login_check）同理提示扫码。
"""
import json
import secrets as _secrets
import time

import requests

# 登录页 JS 内置 RSA 公钥（模数十六进制 + 指数）
HARD_CODED_MODULUS = (
    "d3bcef1f00424f3261c89323fa8cdfa12bbac400d9fe8bb627e8d27a44bd5d59"
    "dce559135d678a8143beb5b8d7056c4e1f89c4e1f152470625b7b41944a97f"
    "02da6f605a49a93ec6eb9cbaf2e7ac2b26a354ce69eb265953d2c29e395d6d8"
    "c1cdb688978551aa0f7521f290035fad381178da0bea8f9e6adce39020f513133fb"
)
HARD_CODED_EXPONENT = "10001"

LOGIN_DO_URL = "https://passport.goofish.com/newlogin/login.do?appName=xianyu&fromSite=77"

_UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
       "(KHTML, like Gecko) Chrome/146.0.0.0 Safari/537.36")

LOGIN_HEADERS = {
    "Accept": "application/json, text/plain, */*",
    "Content-Type": "application/x-www-form-urlencoded",
    "User-Agent": _UA,
    "sec-ch-ua": '"Google Chrome";v="146", "Not=A?Brand";v="8", "Chromium";v="146"',
    "sec-ch-ua-mobile": "?0",
    "sec-ch-ua-platform": '"Win32"',
    "accept-language": "zh-CN,zh;q=0.9,en;q=0.8",
    "sec-fetch-dest": "empty",
    "sec-fetch-mode": "cors",
    "sec-fetch-site": "same-origin",
    "Origin": "https://passport.goofish.com",
    "Referer": "https://passport.goofish.com/",
}

FORM_FIXED = {
    "keepLogin": "false",
    "isIframe": "true",
    "documentReferer": "https://www.goofish.com/",
    "defaultView": "password",
    "appName": "xianyu",
    "appEntrance": "web",
    "bizParams": "taobaoBizLoginFrom=web&renderRefer=https%3A%2F%2Fwww.goofish.com%2F",
    "mainPage": "false",
    "isMobile": "false",
    "lang": "zh_CN",
    "returnUrl": "",
    "fromSite": "77",
    "weiBoMpBridge": "",
    "jsVersion": "0.10.36",
    "screenPixel": "1920x1080",
    "navlanguage": "zh-CN",
    "navUserAgent": _UA,
    "navPlatform": "Win32",
    "umidGetStatusVal": "255",
    "umidTag": "SERVER",
}


def _js_string_to_utf8_bytes(s: str) -> bytes:
    """模拟登录页 JS 的字符串转 UTF-8 字节逻辑（与 JS 端逐字节一致）"""
    out = bytearray()
    for ch in s:
        c = ord(ch)
        if c < 128:
            out.append(c)
        elif c < 2048:
            out.append((c >> 6) | 192)
            out.append((c & 63) | 128)
        else:
            out.append((c >> 12) | 224)
            out.append(((c >> 6) & 63) | 128)
            out.append((c & 63) | 128)
    return bytes(out)


def generate_password2(password: str,
                       modulus_hex: str = HARD_CODED_MODULUS,
                       exponent_hex: str = HARD_CODED_EXPONENT) -> str:
    """生成 login.do 所需的 password2（RSA PKCS#1 v1.5 加密后的十六进制串）"""
    n = int(modulus_hex.strip().lower().removeprefix("0x"), 16)
    e = int(exponent_hex.strip().lower().removeprefix("0x"), 16)
    key_bytes = (n.bit_length() + 7) // 8
    msg = _js_string_to_utf8_bytes(password)
    if key_bytes < len(msg) + 11:
        raise ValueError("密码过长，超出 RSA 公钥可加密长度")
    ps_len = key_bytes - len(msg) - 3
    ps = bytearray()
    while len(ps) < ps_len:
        ps.append(_secrets.randbelow(255) + 1)  # 1..255 保证非零
    padded = bytes([0, 2]) + bytes(ps) + bytes([0]) + msg
    c = pow(int.from_bytes(padded, "big"), e, n)
    h = format(c, "x")
    return ("0" + h) if len(h) % 2 else h


def password_login(login_id: str, password: str, timeout: int = 20) -> dict:
    """账号密码协议登录。

    返回 {ok, cookie_str, unb, branch, msg}
    branch: success / slider / face / fail / unknown / network
    """
    login_id = (login_id or "").strip()
    if not login_id or not password:
        return {"ok": False, "branch": "fail", "msg": "手机号或密码为空"}

    session = requests.Session()
    form = dict(FORM_FIXED)
    form["loginId"] = login_id
    try:
        form["password2"] = generate_password2(password)
    except Exception as e:
        return {"ok": False, "branch": "fail", "msg": f"密码加密失败：{e}"}

    try:
        r = session.post(LOGIN_DO_URL, data=form, headers=LOGIN_HEADERS, timeout=timeout)
        body = r.json()
    except Exception as e:
        return {"ok": False, "branch": "network", "msg": f"登录请求失败：{e}"[:150]}

    # ① 滑块：ret 含 FAIL_SYS_USER_VALIDATE
    ret = body.get("ret")
    if isinstance(ret, list) and any("FAIL_SYS_USER_VALIDATE" in str(x) for x in ret):
        return {"ok": False, "branch": "slider",
                "msg": "触发了闲鱼滑块验证，协议登录无法自动通过，请改用扫码登录"}

    data = ((body.get("content") or {}).get("data")) or {}

    # ② 人脸
    if data.get("iframeRedirect") and data.get("iframeRedirectUrl"):
        return {"ok": False, "branch": "face",
                "msg": "触发了闲鱼人脸验证，请改用扫码登录"}

    # ③ 直接成功
    if data.get("loginResult") == "success" or data.get("st") == "success":
        # 访问首页补齐 cookie2 等主站 Cookie
        try:
            session.get("https://www.goofish.com/",
                        headers={"User-Agent": _UA}, timeout=timeout,
                        allow_redirects=True)
        except Exception:
            pass
        cookie_str = "; ".join(f"{c.name}={c.value}" for c in session.cookies)
        unb = ""
        for part in cookie_str.split(";"):
            if "=" in part:
                k, v = part.split("=", 1)
                if k.strip() == "unb":
                    unb = v.strip()
                    break
        if not unb:
            return {"ok": False, "branch": "unknown",
                    "msg": "登录成功但未获取到用户标识（unb），请改用扫码登录"}
        return {"ok": True, "branch": "success", "cookie_str": cookie_str, "unb": unb,
                "msg": "密码登录成功"}

    # ④ 失败
    if data.get("titleMsg"):
        return {"ok": False, "branch": "fail", "msg": str(data.get("titleMsg"))[:80]}
    return {"ok": False, "branch": "unknown",
            "msg": "登录响应无法识别，请改用扫码登录",
            "raw": json.dumps(body, ensure_ascii=False)[:200]}
